package org.integratedmodelling.geospatial.adapters;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URL;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import java.util.TreeMap;
import org.geotools.http.HTTPResponse;
import org.geotools.http.SimpleHttpClient;

/** GeoTools GML transport using the same scoped access as WFS discovery and GeoJSON requests. */
final class WfsHttpClient extends SimpleHttpClient {
  private final AdapterCredentials.HttpAccess access;

  WfsHttpClient(AdapterCredentials.HttpAccess access) { this.access = access; }

  @Override public HTTPResponse get(URL url) throws IOException { return get(url, Map.of()); }

  @Override
  public HTTPResponse get(URL url, Map<String, String> headers) throws IOException {
    return send(url, null, null, headers);
  }

  @Override
  public HTTPResponse post(URL url, InputStream input, String contentType) throws IOException {
    return post(url, input, contentType, Map.of());
  }

  @Override
  public HTTPResponse post(URL url, InputStream input, String contentType, Map<String, String> headers) throws IOException {
    byte[] bytes = input.readNBytes(1024 * 1024 + 1);
    if (bytes.length > 1024 * 1024) throw new IOException("WFS XML request exceeds the byte budget");
    return send(url, HttpRequest.BodyPublishers.ofByteArray(bytes), contentType, headers);
  }

  private HTTPResponse send(URL url, HttpRequest.BodyPublisher body, String contentType, Map<String, String> headers)
      throws IOException {
    URI uri = URI.create(url.toExternalForm());
    var scoped = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
    if (headers != null) scoped.putAll(headers);
    scoped.remove("Authorization");
    scoped.remove("Content-Type");
    String header = access.forDestination(uri);
    if (header != null) scoped.put("Authorization", header);
    return new Response(CatalogueHttp.send(uri, body, contentType == null ? "text/xml" : contentType, scoped, false));
  }

  private record Response(HttpResponse<InputStream> response) implements HTTPResponse {
    @Override public void dispose() {
      try { response.body().close(); }
      catch (IOException ignored) { /* Closing an abandoned HTTP response requires no retry. */ }
    }

    @Override public String getContentType() { return getResponseHeader("Content-Type"); }
    @Override public String getResponseHeader(String name) { return response.headers().firstValue(name).orElse(null); }
    @Override public InputStream getResponseStream() { return response.body(); }
    @Override public String getResponseCharset() {
      String type = getContentType();
      if (type != null) for (String part : type.split(";")) {
        String value = part.trim();
        if (value.regionMatches(true, 0, "charset=", 0, "charset=".length())) {
          return value.substring("charset=".length()).replace("\"", "");
        }
      }
      return null;
    }
  }
}
