package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.integratedmodelling.klab.api.knowledge.Resource;

/** A resource's asset key, band alias, or metadata predicate. */
record StacAssetSelection(String key, List<Field> path, String value, String source) {
  private static final Pattern FIELD = Pattern.compile("([\\w:-]+)(?:\\[([0-9]+)\\])?");
  private static final Set<String> PRESENTATION_ROLES = Set.of("thumbnail", "overview", "metadata");

  record Field(String name, int index) {}
  record Match(String id, JsonNode data, int band) {}

  static StacAssetSelection from(Resource resource) {
    var parameters = resource.getParameters();
    String key = nonblank(parameters.get("asset", String.class));
    String selector = nonblank(parameters.get("jsonSelector", String.class));
    String value = parameters.get("jsonValue", String.class);
    String source = nonblank(parameters.get("assetSource", String.class));
    if (source != null && !source.equals("collection") && !source.equals("item")) {
      throw new IllegalArgumentException("assetSource must be collection or item");
    }
    if (selector == null) {
      if (nonblank(value) != null) throw new IllegalArgumentException("jsonValue requires jsonSelector");
      if (key == null && source != null) throw new IllegalArgumentException("assetSource requires an asset selection");
      return new StacAssetSelection(key, List.of(), null, source);
    }
    if (key != null || value == null) {
      throw new IllegalArgumentException("Use asset or the jsonSelector and jsonValue pair");
    }
    if (selector.startsWith("assets.")) selector = selector.substring("assets.".length());
    if (selector.length() > 512) throw new IllegalArgumentException("STAC asset selector is too long");
    var path = new ArrayList<Field>();
    for (String token : selector.split("\\.", -1)) {
      var matcher = FIELD.matcher(token);
      if (!matcher.matches()) throw new IllegalArgumentException("Invalid STAC selector field: " + token);
      path.add(new Field(matcher.group(1), matcher.group(2) == null ? -1 : Integer.parseInt(matcher.group(2))));
    }
    return new StacAssetSelection(null, List.copyOf(path), value, source);
  }

  static String nonblank(String text) {
    return text == null || text.isBlank() ? null : text.strip();
  }

  boolean footprints() { return key == null && path.isEmpty(); }

  Match match(JsonNode assets, boolean bandAliases) {
    if (footprints()) return null;
    if (key != null && assets.has(key) && !presentationOnly(assets.get(key))) {
      return new Match(key, assets.get(key), -1);
    }
    Match result = null;
    for (var entry : assets.properties()) {
      if (presentationOnly(entry.getValue())) continue;
      Match candidate = match(entry, bandAliases);
      if (candidate == null) continue;
      if (result != null) {
        throw new IllegalArgumentException("Ambiguous STAC asset selection: " + result.id() + ", " + candidate.id());
      }
      result = candidate;
    }
    return result;
  }

  static boolean presentationOnly(JsonNode asset) {
    var roles = asset.path("roles");
    if (!roles.isArray() || roles.isEmpty()) return false;
    for (var role : roles) {
      if (!PRESENTATION_ROLES.contains(role.asText())) return false;
    }
    return true;
  }

  private Match match(Map.Entry<String, JsonNode> entry, boolean bandAliases) {
    JsonNode asset = entry.getValue();
    if (key == null) {
      var first = path.getFirst();
      JsonNode field = switch (first.name()) {
        case "id" -> TextNode.valueOf(entry.getKey());
        case "epsg" -> asset.path("proj:epsg");
        default -> asset.path(first.name());
      };
      return matches(index(field, first.index()), 1) ? new Match(entry.getKey(), asset, -1) : null;
    }
    if (!bandAliases) return null;
    JsonNode bands = asset.has("bands") ? asset.path("bands") : asset.path("eo:bands");
    for (int i = 0; i < bands.size(); i++) {
      if (key.equals(bands.get(i).path("name").asText())) return new Match(entry.getKey(), asset, i);
    }
    return null;
  }

  private boolean matches(JsonNode node, int next) {
    if (node.isArray()) {
      for (JsonNode child : node) if (matches(child, next)) return true;
      return false;
    }
    if (next == path.size()) {
      if (node.isNumber()) {
        try { return node.decimalValue().compareTo(new BigDecimal(value)) == 0; }
        catch (NumberFormatException ignored) { return false; }
      }
      return node.isBoolean() ? node.asText().equalsIgnoreCase(value)
          : node.isTextual() && node.asText().equals(value);
    }
    Field field = path.get(next);
    return matches(index(node.path(field.name()), field.index()), next + 1);
  }

  private static JsonNode index(JsonNode node, int index) {
    return index < 0 ? node : node.path(index);
  }
}
