package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import java.util.TreeMap;

/** Source raster codes and their labels, grouped by the band declaring them. */
final class StacClassification {
  static final String METADATA = "stac.classification";
  private static final String DEFAULT = "default";
  private final Map<String, Map<String, String>> bands = new TreeMap<>();

  void add(JsonNode asset) {
    add(DEFAULT, asset);
    for (String extension : new String[]{"bands", "raster:bands"}) {
      var nodes = asset.path(extension);
      for (int band = 0; band < nodes.size(); band++) add(Integer.toString(band), nodes.get(band));
    }
  }

  private void add(String band, JsonNode node) {
    var labels = new TreeMap<String, String>();
    for (var entry : node.path("file:values")) {
      String summary = entry.path("summary").asText(null);
      for (var value : entry.path("values")) label(labels, value, summary);
    }
    var modern = new TreeMap<String, String>();
    for (var entry : node.path("classification:classes")) {
      String name = entry.path("name").asText(null);
      label(modern, entry.path("value"), entry.path("title").asText(name));
    }
    labels.putAll(modern);
    if (!labels.isEmpty()) merge(bands.computeIfAbsent(band, ignored -> new TreeMap<>()), labels);
  }

  private static void label(Map<String, String> labels, JsonNode value, String label) {
    if (label == null || label.isBlank()) throw new IllegalArgumentException("STAC class lacks a label");
    try {
      long code = new java.math.BigDecimal(value.asText()).longValueExact();
      if (code < -9007199254740991L || code > 9007199254740991L) throw new ArithmeticException();
      put(labels, Long.toString(code), label);
    } catch (NumberFormatException | ArithmeticException e) {
      throw new IllegalArgumentException("STAC raster class code must be an exactly representable integer");
    }
  }

  static void merge(Map<String, String> target, Map<String, String> other) {
    other.forEach((code, label) -> put(target, code, label));
  }

  private static void put(Map<String, String> labels, String code, String label) {
    String previous = labels.putIfAbsent(code, label);
    if (previous != null && !previous.equals(label)) {
      throw new IllegalArgumentException("Conflicting STAC classification labels for raster code " + code);
    }
  }

  Map<String, String> band(int band) {
    var result = new TreeMap<>(bands.getOrDefault(DEFAULT, Map.of()));
    result.putAll(bands.getOrDefault(Integer.toString(band), Map.of()));
    return result;
  }

  String metadata() {
    return bands.isEmpty() ? null : FeatureWriter.JSON.valueToTree(bands).toString();
  }
}
