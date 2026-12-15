package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import org.integratedmodelling.klab.api.scope.Scope;

/** Transport for a single authorized invocation against an openEO 1.x backend. */
final class OpenEOClient {
  private static final int JSON_LIMIT = 1024 * 1024;
  final URI backend;
  final Scope scope;
  final String credentialId;
  private final String credentialEndpoint;
  private final long deadline;
  private final JsonNode capabilities;
  private String authorization;

  OpenEOClient(URI backend, Scope scope, String reference, Duration timeout) throws IOException {
    this.backend = checkedBackend(backend);
    this.scope = scope;
    deadline = System.nanoTime() + timeout.toNanos();
    var credentials = AdapterCredentials.resolve(this.backend, scope, reference);
    credentialId = credentials == null ? "" : Objects.toString(credentials.getId(), "");
    credentialEndpoint = credentials == null ? null : credentials.getEndpoint();
    if (credentials != null) {
      authorization = AdapterCredentials.http(credentials).header();
      if ("basic".equals(credentials.getScheme())) {
        String token = json("GET", "credentials/basic", null, 200).path("access_token").asText();
        if (token.isBlank() || token.chars().anyMatch(Character::isWhitespace)) {
          throw new IOException("openEO Basic login returned no usable access token");
        }
        authorization = "Bearer basic//" + token;
      }
    }
    capabilities = json("GET", "", null, 200);
    if (!capabilities.path("api_version").asText().matches("1\\.[0-9]+(?:\\.[0-9]+)?(?:[-+].*)?")) {
      throw new IOException("The openEO backend must advertise an API version in the 1.x series");
    }
  }

  static URI checkedBackend(URI uri) {
    checkUrl(uri);
    if (uri.getRawQuery() != null || !uri.equals(uri.normalize())) {
      throw new IllegalArgumentException("Use an openEO API root without query or dot segments");
    }
    String root = uri.toASCIIString().replaceAll("/+$", "");
    return URI.create(root + "/");
  }

  private static void checkUrl(URI uri) {
    if (!CatalogueHttp.isHttp(uri) || uri.getRawFragment() != null) {
      throw new IllegalArgumentException("Expected an HTTP(S) URL without user info or fragment");
    }
    String host = uri.getHost();
    if (!"https".equalsIgnoreCase(uri.getScheme()) && !host.equals("127.0.0.1")
        && !host.equalsIgnoreCase("localhost") && !host.equals("[::1]")) {
      throw new IllegalArgumentException("openEO requires HTTPS outside loopback fixtures");
    }
  }

  boolean supports(String method, String path) {
    for (JsonNode endpoint : capabilities.path("endpoints")) {
      if (path.equals(endpoint.path("path").asText())) {
        for (JsonNode advertised : endpoint.path("methods")) if (method.equals(advertised.asText())) return true;
      }
    }
    return false;
  }

  void require(String method, String path) throws IOException {
    if (!supports(method, path)) throw new IOException("openEO backend does not advertise " + method + " " + path);
  }

  void validate(ObjectNode process) throws IOException {
    if (supports("POST", "/validation")) {
      var validation = json("POST", "validation", process, 200);
      var errors = validation.path("errors");
      if (!errors.isArray()) throw new IOException("Invalid openEO validation response");
      if (!errors.isEmpty()) throw new IOException("openEO rejected the process graph at validation");
    }
  }

  JsonNode json(String method, String path, JsonNode body, int expected) throws IOException {
    try (var response = api(method, backend.resolve(path), body)) {
      response.expect(expected);
      return response.json();
    }
  }

  JsonNode definition(URI uri) throws IOException {
    checkUrl(uri);
    try (var response = request("GET", uri, null, withinBackend(uri), false)) {
      response.expect(200);
      return response.json();
    }
  }

  Response asset(URI uri) throws IOException {
    return request("GET", uri, null, withinBackend(uri), false);
  }

  Response api(String method, URI uri, JsonNode body) throws IOException {
    if (!withinBackend(uri)) throw new IOException("openEO API link leaves the configured backend");
    return request(method, uri, body, true, false);
  }

  Response cancel(URI results) throws IOException {
    if (!withinBackend(results)) throw new IOException("openEO cancellation leaves the configured backend");
    return request("DELETE", results, null, true, true);
  }

  private boolean withinBackend(URI uri) {
    return uri.equals(uri.normalize()) && AdapterCredentials.matches(backend.toString(), uri);
  }

  void checkActive() throws IOException {
    if (Thread.currentThread().isInterrupted() || cancelled()) throw new InterruptedIOException("openEO invocation interrupted");
    if (deadline - System.nanoTime() <= 0) throw new SocketTimeoutException("openEO invocation deadline reached");
  }

  boolean cancelled() {
    return scope != null && scope.getStatus() == Scope.Status.INTERRUPTED;
  }

  private Response request(String method, URI uri, JsonNode body, boolean useBackendAuth, boolean cleanup)
      throws IOException {
    checkUrl(uri);
    if (!cleanup) checkActive();
    if (useBackendAuth && authorization != null && !AdapterCredentials.matches(credentialEndpoint, uri)) {
      throw new SecurityException("openEO request leaves the credential endpoint");
    }
    int timeout = cleanup ? 5000 : (int) Math.min(60_000, Math.max(1, (deadline - System.nanoTime()) / 1_000_000));
    var connection = (HttpURLConnection) uri.toURL().openConnection();
    connection.setInstanceFollowRedirects(false);
    connection.setConnectTimeout(timeout);
    connection.setReadTimeout(timeout);
    connection.setRequestMethod(method);
    if (useBackendAuth && authorization != null) connection.setRequestProperty("Authorization", authorization);
    try {
      if (body != null || "POST".equals(method)) {
        byte[] bytes = body == null ? new byte[0] : FeatureWriter.JSON.writeValueAsBytes(body);
        if (bytes.length > JSON_LIMIT) throw new IOException("openEO request exceeds the graph size budget");
        connection.setDoOutput(true);
        connection.setFixedLengthStreamingMode(bytes.length);
        if (body != null) connection.setRequestProperty("Content-Type", "application/json");
        try (var output = connection.getOutputStream()) { output.write(bytes); }
      }
      return new Response(connection, method, connection.getResponseCode());
    } catch (IOException | RuntimeException error) {
      connection.disconnect();
      // Transport exception messages can contain complete, signed result URLs.
      if (error instanceof SocketTimeoutException) throw new SocketTimeoutException("openEO " + method + " timed out");
      throw new IOException("openEO " + method + " request could not be completed");
    }
  }

  record Response(HttpURLConnection connection, String method, int status) implements AutoCloseable {
    void expect(int expected) throws IOException {
      if (status != expected) throw new IOException("openEO " + method + " returned HTTP " + status);
    }

    String header(String name) { return connection.getHeaderField(name); }

    InputStream body() throws IOException { return connection.getInputStream(); }

    JsonNode json() throws IOException {
      try (var stream = body()) {
        var bytes = stream.readNBytes(JSON_LIMIT + 1);
        if (bytes.length > JSON_LIMIT) throw new IOException("openEO response exceeds the JSON size budget");
        try {
          var parsed = FeatureWriter.JSON.readTree(bytes);
          if (parsed != null && parsed.isObject()) return parsed;
        } catch (IOException malformed) {
          throw new IOException("Malformed openEO JSON response");
        }
        throw new IOException("Expected an openEO JSON object");
      }
    }

    @Override public void close() { connection.disconnect(); }
  }
}
