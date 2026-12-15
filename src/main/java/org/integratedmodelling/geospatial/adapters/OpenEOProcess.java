package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.digitaltwin.Scheduler;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.knowledge.observation.scale.space.Projection;
import org.integratedmodelling.klab.runtime.scale.space.ShapeImpl;

/** openEO process definition, context bindings and a portable display-only topology. */
record OpenEOProcess(ObjectNode graph, JsonNode declarations, boolean named) {
  private static final int MAX_NODES = 256;
  static final String METADATA = "openeo.processGraph";
  private static final List<String> BINDINGS = List.of(
      "space.bbox", "space.shape", "space.resolution", "space.projection", "time.extent", "time.year");

  static String option(Resource resource, String name) {
    return StacAssetSelection.nonblank(resource.getParameters().get(name, String.class));
  }

  static OpenEOProcess load(Resource resource, OpenEOClient client) throws IOException {
    Object inline = resource.getParameters().get("processGraph");
    String namespace = option(resource, "namespace");
    String processId = option(resource, "processId");
    var files = resource.getLocalFiles().stream().filter(file -> file.getName().equals("process.json")).toList();
    int sources = (inline == null ? 0 : 1) + (namespace == null ? 0 : 1) + files.size();
    if (sources > 1 || (sources == 0 && processId == null)) {
      throw new IllegalArgumentException("Configure one openEO process definition or a backend processId");
    }
    if (sources == 0) {
      checkProcessId(processId);
      var graph = FeatureWriter.JSON.createObjectNode();
      var call = graph.putObject("call");
      call.put("process_id", processId).putObject("arguments");
      String processNamespace = option(resource, "processNamespace");
      if (processNamespace != null) call.put("namespace", processNamespace);
      String format = option(resource, "format");
      if ("save_result".equals(processId)) {
        call.put("result", true);
      } else {
        var save = graph.putObject("save");
        save.put("process_id", "save_result").put("result", true);
        var args = save.putObject("arguments");
        args.putObject("data").put("from_node", "call");
        args.put("format", format == null ? "GTiff" : format);
      }
      return new OpenEOProcess(graph, FeatureWriter.JSON.createArrayNode(), true);
    }
    JsonNode definition;
    if (inline != null) definition = json(inline);
    else if (namespace != null) definition = client.definition(URI.create(namespace));
    else {
      try (var stream = Files.newInputStream(files.getFirst().toPath())) {
        byte[] bytes = stream.readNBytes(1024 * 1024 + 1);
        if (bytes.length > 1024 * 1024) throw new IOException("openEO definition exceeds the JSON size budget");
        definition = FeatureWriter.JSON.readTree(bytes);
      }
    }
    if (definition == null || !definition.isObject()) throw new IllegalArgumentException("Expected an openEO process object");
    if (processId != null && definition.hasNonNull("id") && !processId.equals(definition.path("id").asText())) {
      throw new IllegalArgumentException("Configured processId differs from the openEO definition");
    }
    var nodes = definition.has("process_graph") ? definition.get("process_graph") : definition;
    if (!(nodes instanceof ObjectNode graph)) throw new IllegalArgumentException("Expected an openEO process_graph object");
    return new OpenEOProcess(graph, definition.path("parameters"), false);
  }

  ObjectNode bind(Resource resource, Urn urn, Geometry geometry, Scheduler.Event event) throws IOException {
    var arguments = FeatureWriter.JSON.createObjectNode();
    var known = new HashSet<String>();
    for (JsonNode declaration : declarations) {
      String name = declaration.path("name").asText();
      if (name.isBlank() || !known.add(name)) throw new IllegalArgumentException("Invalid openEO parameter declaration");
      if (declaration.has("default")) arguments.set(name, declaration.get("default"));
      else if (declaration.path("optional").asBoolean()) arguments.putNull(name);
    }
    collectParameters(graph, known);
    Object configured = resource.getParameters().get("arguments");
    if (configured != null) {
      var node = json(configured);
      if (!(node instanceof ObjectNode object)) throw new IllegalArgumentException("openEO arguments must be a JSON object");
      object.properties().forEach(entry -> {
        checkArgument(known, entry.getKey());
        arguments.set(entry.getKey(), entry.getValue());
      });
    }
    if (urn != null) for (var entry : urn.getParameters().entrySet()) {
      String key = entry.getKey();
      if (key.startsWith("arg.") || known.contains(key)) {
        String argument = key.startsWith("arg.") ? key.substring(4) : key;
        checkArgument(known, argument);
        arguments.set(argument, argumentValue(entry.getValue()));
      }
    }
    var boundNames = new HashSet<String>();
    for (String binding : BINDINGS) {
      String parameter = option(resource, binding);
      if (parameter == null) continue;
      checkArgument(known, parameter);
      if (!boundNames.add(parameter)) throw new IllegalArgumentException("Duplicate openEO context binding for " + parameter);
      arguments.set(parameter, context(binding, geometry, event));
    }
    if (named) {
      var copy = graph.deepCopy();
      ((ObjectNode) copy.get("call")).set("arguments", arguments);
      return copy;
    }
    return (ObjectNode) substitute(graph, arguments);
  }

  private void checkArgument(Set<String> known, String name) {
    if (name.isBlank() || !named && !known.contains(name)) {
      throw new IllegalArgumentException("Unknown openEO argument " + name);
    }
  }

  private static JsonNode json(Object input) throws IOException {
    if (input instanceof String string) {
      if (string.length() > 1024 * 1024) throw new IllegalArgumentException("openEO JSON exceeds the size budget");
      return FeatureWriter.JSON.readTree(string);
    }
    return FeatureWriter.JSON.valueToTree(input);
  }

  private static JsonNode argumentValue(String text) {
    try {
      var node = FeatureWriter.JSON.readTree(text);
      if (node != null && !node.isMissingNode()) return node;
    } catch (IOException ignored) { /* Legacy plain-text URN inputs are literal strings. */ }
    return FeatureWriter.JSON.getNodeFactory().textNode(text);
  }

  private static void collectParameters(JsonNode node, Set<String> names) {
    if (node.has("from_parameter")) names.add(node.path("from_parameter").asText());
    if (!node.has("process_graph")) for (var child : node) collectParameters(child, names);
  }

  private static JsonNode substitute(JsonNode node, ObjectNode arguments) {
    if (node.has("from_parameter")) {
      String name = node.path("from_parameter").asText();
      if (!arguments.has(name)) throw new IllegalArgumentException("Missing openEO argument " + name);
      return arguments.get(name);
    }
    if (node.isArray()) {
      var copy = FeatureWriter.JSON.createArrayNode();
      for (JsonNode child : node) copy.add(substitute(child, arguments));
      return copy;
    }
    if (node.isObject() && !node.has("process_graph")) {
      var copy = FeatureWriter.JSON.createObjectNode();
      node.properties().forEach(entry -> copy.set(entry.getKey(), substitute(entry.getValue(), arguments)));
      return copy;
    }
    // Callback parameters belong to the parent process (e.g. reduce_dimension's data).
    return node;
  }

  private static JsonNode context(String binding, Geometry geometry, Scheduler.Event event) {
    if (geometry == null) throw new IllegalArgumentException("openEO context binding requires invocation geometry");
    var scale = Scale.create(geometry);
    if (binding.startsWith("time.")) {
      var time = event != null && event.hasTime() ? event.getTime() : scale.getTime();
      if (time == null || time.getStart() == null || time.getEnd() == null) {
        throw new IllegalArgumentException("openEO time binding requires a bounded interval");
      }
      var start = Instant.ofEpochMilli(time.getStart().getMilliseconds());
      var end = Instant.ofEpochMilli(time.getEnd().getMilliseconds());
      if (!end.isAfter(start)) throw new IllegalArgumentException("openEO time extent must be nonempty");
      if ("time.extent".equals(binding)) return FeatureWriter.JSON.createArrayNode().add(start.toString()).add(end.toString());
      var year = start.atZone(ZoneOffset.UTC);
      if (!year.withDayOfYear(1).toLocalDate().atStartOfDay(ZoneOffset.UTC).toInstant().equals(start)
          || !year.plusYears(1).toInstant().equals(end)) {
        throw new IllegalArgumentException("time.year requires one complete UTC calendar year");
      }
      return FeatureWriter.JSON.valueToTree(year.getYear());
    }
    var space = scale.getSpace();
    if (space == null || space.getEnvelope() == null) throw new IllegalArgumentException("openEO requires a spatial extent");
    return switch (binding) {
      case "space.shape" -> FeatureWriter.JSON.valueToTree(
          ShapeImpl.promote(space.getGeometricShape()).transform(Projection.getLatLon()).asGeoJSON());
      case "space.bbox" -> {
        try {
          var bounds = Geotools.checkEnvelope(space.getEnvelope()).transform(DefaultGeographicCRS.WGS84, true);
          yield FeatureWriter.JSON.createObjectNode().put("west", bounds.getMinX()).put("south", bounds.getMinY())
              .put("east", bounds.getMaxX()).put("north", bounds.getMaxY()).put("crs", 4326);
        } catch (Exception failure) {
          throw new IllegalArgumentException("Cannot transform the openEO invocation bounds", failure);
        }
      }
      case "space.resolution" -> {
        var shape = geometry.dimension(Geometry.Dimension.Type.SPACE).getShape();
        if (shape.size() != 2 || shape.getFirst() <= 0) throw new IllegalArgumentException("space.resolution requires a grid");
        yield FeatureWriter.JSON.valueToTree(Geotools.checkEnvelope(space.getEnvelope()).getWidth() / shape.getFirst());
      }
      case "space.projection" -> {
        var crs = Geotools.checkEnvelope(space.getEnvelope()).getCoordinateReferenceSystem();
        try {
          Integer epsg = org.geotools.referencing.CRS.lookupEpsgCode(crs, true);
          yield FeatureWriter.JSON.valueToTree(epsg == null ? crs.toWKT() : epsg);
        } catch (Exception failure) {
          throw new IllegalArgumentException("Cannot identify the openEO invocation CRS", failure);
        }
      }
      default -> throw new IllegalArgumentException("Unknown openEO context binding");
    };
  }

  ObjectNode displayGraph() {
    return FeatureWriter.JSON.createObjectNode().put("version", 1)
        .set("graph", topology(graph, new GraphBudget()));
  }

  String digest() throws IOException {
    var definition = FeatureWriter.JSON.createObjectNode();
    definition.set("process_graph", graph);
    if (declarations.isArray()) definition.set("parameters", declarations);
    return digest(definition);
  }

  static String digest(JsonNode node) throws IOException {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
          .digest(FeatureWriter.JSON.writeValueAsBytes(canonical(node))));
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  static void checkBoundGraph(JsonNode graph) {
    topology(graph, new GraphBudget());
  }

  private static final class GraphBudget {
    int nodes = MAX_NODES;
    int edges = 2048;
  }

  private static ObjectNode topology(JsonNode graph, GraphBudget remaining) {
    if (!graph.isObject() || graph.isEmpty()) throw new IllegalArgumentException("openEO process graph must contain nodes");
    var nodes = FeatureWriter.JSON.createArrayNode();
    var edges = FeatureWriter.JSON.createArrayNode();
    var dependencies = new LinkedHashMap<String, List<String>>();
    int resultNodes = 0;
    for (var entry : graph.properties()) {
      if (--remaining.nodes < 0) throw new IllegalArgumentException("openEO process graph exceeds the node budget");
      String id = entry.getKey();
      JsonNode node = entry.getValue();
      String process = node.path("process_id").asText();
      checkProcessId(process);
      if (!id.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}") || !node.path("arguments").isObject()
          || node.has("result") && !node.path("result").isBoolean()) {
        throw new IllegalArgumentException("Invalid openEO process node " + id);
      }
      boolean result = node.path("result").asBoolean();
      if (result) resultNodes++;
      var display = nodes.addObject().put("id", id).put("process", process).put("result", result);
      var callbacks = FeatureWriter.JSON.createObjectNode();
      var inputs = new ArrayList<String>();
      for (var argument : node.path("arguments").properties()) {
        describe(argument.getValue(), argument.getKey(), id, edges, callbacks, inputs, remaining);
      }
      if (!callbacks.isEmpty()) display.set("callbacks", callbacks);
      dependencies.put(id, inputs);
    }
    if (resultNodes != 1) throw new IllegalArgumentException("Each openEO graph must have exactly one result node");
    Set<String> visiting = new HashSet<>();
    Set<String> visited = new HashSet<>();
    for (String id : dependencies.keySet()) visit(id, dependencies, visiting, visited);
    var result = FeatureWriter.JSON.createObjectNode();
    result.set("nodes", nodes);
    result.set("edges", edges);
    return result;
  }

  private static void describe(JsonNode value, String path, String id,
      com.fasterxml.jackson.databind.node.ArrayNode edges, ObjectNode callbacks, List<String> inputs, GraphBudget remaining) {
    if (path.length() > 512) throw new IllegalArgumentException("openEO argument path exceeds the graph display budget");
    if (value.has("from_node")) {
      if (--remaining.edges < 0) throw new IllegalArgumentException("openEO process graph exceeds the edge budget");
      String upstream = value.path("from_node").asText();
      inputs.add(upstream);
      edges.addObject().put("source", upstream).put("target", id).put("argument", path);
    } else if (value.has("process_graph")) {
      callbacks.set(path, topology(value.get("process_graph"), remaining));
    } else if (value.isArray()) {
      for (int i = 0; i < value.size(); i++) describe(value.get(i), path + "[" + i + "]", id, edges, callbacks, inputs, remaining);
    } else if (value.isObject()) {
      value.properties().forEach(entry -> describe(entry.getValue(), path + "." + entry.getKey(),
          id, edges, callbacks, inputs, remaining));
    }
  }

  private static void visit(String id, Map<String, List<String>> dependencies, Set<String> visiting, Set<String> visited) {
    if (visited.contains(id)) return;
    if (!dependencies.containsKey(id)) throw new IllegalArgumentException("openEO graph has an unknown node reference");
    if (!visiting.add(id)) throw new IllegalArgumentException("openEO graph contains a cycle");
    for (String upstream : dependencies.get(id)) visit(upstream, dependencies, visiting, visited);
    visiting.remove(id);
    visited.add(id);
  }

  private static void checkProcessId(String id) {
    if (!id.matches("[a-z0-9_]{1,128}")) throw new IllegalArgumentException("Invalid openEO process identifier");
  }

  static JsonNode canonical(JsonNode node) {
    if (node.isObject()) {
      var fields = new TreeMap<String, JsonNode>();
      node.properties().forEach(entry -> fields.put(entry.getKey(), entry.getValue()));
      var ordered = FeatureWriter.JSON.createObjectNode();
      fields.forEach((key, value) -> ordered.set(key, canonical(value)));
      return ordered;
    }
    if (node.isArray()) {
      var ordered = FeatureWriter.JSON.createArrayNode();
      node.forEach(value -> ordered.add(canonical(value)));
      return ordered;
    }
    return node;
  }
}
