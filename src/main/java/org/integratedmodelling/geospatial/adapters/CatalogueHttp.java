package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Element;

public final class CatalogueHttp {
  private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15))
      .followRedirects(HttpClient.Redirect.NORMAL).build();

  private CatalogueHttp() {}

  public static URI query(URI uri, Map<String, String> values) {
    var url = new StringBuilder(uri.toASCIIString());
    for (var entry : values.entrySet()) {
      url.append(url.indexOf("?") < 0 ? '?' : '&').append(quote(entry.getKey())).append('=').append(quote(entry.getValue()));
    }
    return URI.create(url.toString());
  }

  public static String quote(String text) { return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20"); }

  static InputStream open(URI uri, JsonNode post) throws IOException {
    if (!"https".equalsIgnoreCase(uri.getScheme()) && !"http".equalsIgnoreCase(uri.getScheme()))
      throw new IOException("Expected an HTTP catalogue URL");
    var builder = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(90));
    if (post != null) builder.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(post.toString()));
    try {
      var response = CLIENT.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
      if (response.statusCode() / 100 == 2) return response.body();
      response.body().close();
      throw new IOException("Catalogue returned HTTP " + response.statusCode() + " for " + uri.getHost() + uri.getPath());
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException("Catalogue request interrupted");
    }
  }

  static JsonNode json(URI uri, JsonNode post) throws IOException {
    try (var body = open(uri, post)) {
      byte[] page = body.readNBytes(32 * 1024 * 1024 + 1);
      if (page.length > 32 * 1024 * 1024) throw new IOException("Catalogue page exceeds 32 MiB");
      var node = FeatureWriter.JSON.readTree(page);
      if (node == null || !node.isObject()) throw new IOException("Expected a catalogue document");
      return node;
    }
  }

  public static Element xml(InputStream stream) throws Exception {
    var factory = DocumentBuilderFactory.newInstance();
    factory.setNamespaceAware(true);
    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    return factory.newDocumentBuilder().parse(stream).getDocumentElement();
  }
}
