package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.UUID;
import org.geotools.data.geojson.GeoJSONReader;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.knowledge.observation.scale.space.Projection;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.runtime.scale.space.ShapeImpl;
import org.integratedmodelling.klab.utilities.Utils;
import org.locationtech.jts.geom.Envelope;

/** Writes GeoJSON longitude/latitude features through the same local and remote object contract. */
final class FeatureWriter {
  static final ObjectMapper JSON = new ObjectMapper();
  private final Data.Builder output;
  private final Observable individual;
  private final Scale support;
  private final org.locationtech.jts.geom.Geometry region;
  private final String resource;
  private final String nameAttribute;
  private final HashSet<String> seen = new HashSet<>();

  FeatureWriter(Data.Builder output, Observable target, Geometry geometry, Scope scope, String resource) {
    this(output, target, geometry, scope, resource, null);
  }

  FeatureWriter(Data.Builder output, Observable target, Geometry geometry, Scope scope, String resource,
      String nameAttribute) {
    this.output = java.util.Objects.requireNonNull(output, "Missing feature output builder");
    this.individual = target.getSemantics().isCollective() ? target.builder(scope).collective(false).buildObservable() : target;
    if (individual == null || individual.getSemantics().isCollective()) throw new IllegalArgumentException("Expected singular feature semantics");
    this.support = geometry == null ? null : Scale.create(geometry);
    this.region = support == null || support.getSpace() == null ? null : Utils.Space.getStandardizedJTSShape(support);
    this.resource = Urn.removeParameters(resource);
    this.nameAttribute = nameAttribute;
  }

  static Iterable<JsonNode> features(JsonNode document) {
    var crs = document.path("crs").path("properties").path("name").asText("").toUpperCase(java.util.Locale.ROOT);
    if (!crs.isBlank() && !crs.endsWith("CRS84") && !crs.endsWith(":4326") && !crs.endsWith("/4326"))
      throw new IllegalArgumentException("Expected GeoJSON longitude/latitude coordinates, received " + crs);
    return switch (document.path("type").asText()) {
      case "Feature" -> java.util.List.of(document);
      case "FeatureCollection" -> {
        if (!document.path("features").isArray()) throw new IllegalArgumentException("Missing GeoJSON features array");
        yield document.get("features");
      }
      default -> throw new IllegalArgumentException("Expected a GeoJSON Feature or FeatureCollection");
    };
  }

  static org.locationtech.jts.geom.Geometry shape(JsonNode feature) throws IOException {
    if (!"Feature".equals(feature.path("type").asText())) throw new IllegalArgumentException("Expected a GeoJSON Feature");
    var node = feature.get("geometry");
    return node == null || node.isNull() ? null : GeoJSONReader.parseGeometry(node.toString());
  }

  static Envelope extent(JsonNode document) throws IOException {
    var bounds = new Envelope();
    for (var feature : features(document)) {
      var shape = shape(feature);
      if (shape != null) bounds.expandToInclude(shape.getEnvelopeInternal());
    }
    return bounds;
  }

  void write(JsonNode feature, String dataset) throws IOException {
    var geometry = shape(feature);
    var properties = new java.util.LinkedHashMap<String,Object>();
    var fields = feature.path("properties").fields();
    while (fields.hasNext()) {
      var field = fields.next();
      properties.put(field.getKey(), JSON.convertValue(field.getValue(), Object.class));
    }
    String id = feature.path("id").asText("");
    if (id.isEmpty()) id = UUID.nameUUIDFromBytes(feature.toString().getBytes(StandardCharsets.UTF_8)).toString();
    write(geometry, properties, dataset, id);
  }

  void write(org.locationtech.jts.geom.Geometry geometry, java.util.Map<String,?> properties, String dataset, String id) {
    if (geometry == null || geometry.isEmpty() || (region != null && !region.intersects(geometry))) return;
    writeSelected(geometry, properties, dataset, id);
  }

  void writeSelected(org.locationtech.jts.geom.Geometry geometry, java.util.Map<String,?> properties, String dataset, String id) {
    var key = dataset + "\u0000" + id;
    if (!seen.add(key)) return;
    String identity = "geospatial:" + UUID.nameUUIDFromBytes((resource + "\u0000" + key).getBytes(StandardCharsets.UTF_8));
    var location = ShapeImpl.create(geometry, Projection.getLatLon());
    Geometry childGeometry = support == null ? Scale.create(location) : support.with(location);
    Object name = properties.get(nameAttribute == null ? "name" : nameAttribute);
    if (name == null && nameAttribute != null) {
      for (var entry : properties.entrySet()) {
        if (nameAttribute.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null) {
          name = entry.getValue();
          break;
        }
      }
    }
    var child = output.object(java.util.Objects.toString(name, id), individual, childGeometry, Urn.of(identity));
    properties.forEach(child::metadata);
    child.metadata("im:source-feature-id", id);
  }
}
