package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.scope.Scope;
import org.locationtech.jts.geom.Envelope;

/** STAC Item Search, OGC Features collection items and static catalogue links. */
final class StacCatalog {
  record Item(URI base, JsonNode json) {
    String key() { return json.path("collection").asText("") + "/" + json.path("id").asText(); }
    Instant start() { return timestamp("start_datetime"); }
    Instant end() { return timestamp("end_datetime"); }
    private Instant timestamp(String rangeKey) {
      var properties = json.path("properties");
      var node = properties.get("datetime");
      if (node == null || node.isNull()) node = properties.get(rangeKey);
      return node == null || node.isNull() ? null : Instant.parse(node.asText());
    }
    Asset asset(String requested) {
      return asset(new StacAssetSelection(requested, List.of(), null, null));
    }

    Asset asset(StacAssetSelection selection) {
      return resolveAsset(selection.match(json.path("assets"), true), base);
    }
  }

  record Asset(String id, URI uri, JsonNode data, int band) {
    Artifact.Type type() { return classify(data, uri.getPath()); }
  }

  private static Asset resolveAsset(StacAssetSelection.Match match, URI base) {
    if (match == null) return null;
    String href = match.data().path("href").asText();
    if (href.isBlank()) throw new IllegalArgumentException("STAC asset has no href: " + match.id());
    return new Asset(match.id(), base.resolve(href), match.data(), match.band());
  }

  static Artifact.Type classify(JsonNode asset, String path) {
    if (StacAssetSelection.presentationOnly(asset)) {
      throw new IllegalArgumentException("STAC asset has presentation or metadata roles only");
    }
    var mime = asset.path("type").asText("").toLowerCase(Locale.ROOT);
    String name = path == null ? "" : path.toLowerCase(Locale.ROOT);
    if (mime.contains("geo+json") || name.endsWith(".geojson") || mime.equals("application/vnd.geo+json"))
      return Artifact.Type.OBJECT;
    if (mime.contains("tiff") || name.endsWith(".tif") || name.endsWith(".tiff")) return Artifact.Type.NUMBER;
    if (mime.equals("application/json") && name.endsWith(".json")) return Artifact.Type.OBJECT;
    throw new IllegalArgumentException("Unsupported STAC asset media type " + mime + " at " + path);
  }

  record Page(URI uri, JsonNode post) {}
  private record Document(URI uri, JsonNode json) {
    URI base() {
      var self = link(json, "self");
      return self == null ? uri : uri.resolve(self.path("href").asText());
    }
  }

  private final Page landing;
  private final JsonNode document;
  private Envelope bounds;

  // A restored scanner may cover only one shard of the original selection.
  String selectionBounds() {
    if (bounds == null) return "all";
    var bytes = java.nio.ByteBuffer.allocate(32).putDouble(bounds.getMinX()).putDouble(bounds.getMaxX())
        .putDouble(bounds.getMinY()).putDouble(bounds.getMaxY()).array();
    return HexFormat.of().formatHex(bytes);
  }

  void restoreBounds(String encoded) throws IOException {
    if ("all".equals(encoded)) {
      bounds = null;
      return;
    }
    var bytes = java.nio.ByteBuffer.wrap(HexFormat.of().parseHex(encoded));
    var requested = new Envelope(bytes.getDouble(), bytes.getDouble(), bytes.getDouble(), bytes.getDouble());
    if (!Double.isFinite(requested.getWidth()) || !Double.isFinite(requested.getHeight())
        || bounds != null && !requested.covers(bounds)) throw new IOException("Invalid STAC selection extent");
    bounds = requested;
  }
  private Instant start;
  private final Instant end;

  void includePredecessors(long earliest) {
    if (start != null && earliest < start.toEpochMilli()) start = Instant.ofEpochMilli(earliest);
  }

  boolean covers(List<Item> items) throws IOException {
    if (bounds == null) return true;
    var factory = new org.locationtech.jts.geom.GeometryFactory();
    var target = factory.toGeometry(bounds);
    var parts = new ArrayList<org.locationtech.jts.geom.Geometry>();
    for (var item : items) {
      var shape = FeatureWriter.shape(item.json());
      if (shape == null) {
        var box = item.json().path("bbox");
        if (box.size() != 4 && box.size() != 6) continue;
        int n = box.size() / 2;
        shape = factory.toGeometry(new Envelope(box.get(0).asDouble(), box.get(n).asDouble(),
            box.get(1).asDouble(), box.get(n + 1).asDouble()));
      }
      if (shape.covers(target)) return true;
      parts.add(shape);
    }
    return !parts.isEmpty() && org.locationtech.jts.operation.union.UnaryUnionOp.union(parts).covers(target);
  }
  final StacAccess access;

  StacCatalog(String url, Geometry geometry) throws Exception {
    this(url, geometry, null);
  }

  StacCatalog(String url, Geometry geometry, Scope scope) throws Exception {
    this(url, geometry, scope, null);
  }

  StacCatalog(String url, Geometry geometry, Scope scope,
      org.integratedmodelling.klab.api.collections.Parameters<String> parameters) throws Exception {
    this(URI.create(url), geometry, StacAccess.create(scope, URI.create(url), parameters));
  }

  private StacCatalog(URI uri, Geometry geometry, StacAccess access) throws Exception {
    this(fetch(uri, access), geometry, access);
  }

  static StacCatalog open(Resource resource, Geometry geometry, Scope scope) throws Exception {
    var parameters = resource.getParameters();
    String url = StacAssetSelection.nonblank(parameters.get("collection", String.class));
    if (url != null) return new StacCatalog(url, geometry, scope, parameters);
    String catalogue = StacAssetSelection.nonblank(parameters.get("catalogUrl", String.class));
    String id = StacAssetSelection.nonblank(parameters.get("collectionId", String.class));
    if (catalogue == null || id == null) {
      throw new IllegalArgumentException("Configure collection or both catalogUrl and collectionId");
    }
    var access = StacAccess.create(scope, URI.create(catalogue), parameters);
    var root = fetch(URI.create(catalogue), access);
    var index = link(root.json(), "data");
    if (index == null) index = link(root.json(), "collections");
    if (index != null) {
      URI collections = root.base().resolve(index.path("href").asText());
      if (collections.getRawQuery() == null) {
        return selectedCollection(fetch(childUri(collections, id), access), id, geometry, access);
      }
    }
    if (root.json().path("type").asText().equals("Catalog") || index != null) {
      for (var entry : collections(root, access)) {
        if (entry.json().path("id").asText().equals(id)) return selectedCollection(entry, id, geometry, access);
      }
    }
    return selectedCollection(fetch(appendPath(root.uri(), "collections/" + CatalogueHttp.quote(id)), access), id, geometry, access);
  }

  private static StacCatalog selectedCollection(Document entry, String id, Geometry geometry, StacAccess access) throws Exception {
    if (!"Collection".equals(entry.json().path("type").asText()) || !id.equals(entry.json().path("id").asText())) {
      throw new IOException("STAC response does not describe collection " + id);
    }
    return new StacCatalog(entry, geometry, access);
  }

  private static URI childUri(URI base, String id) {
    return appendPath(base, CatalogueHttp.quote(id));
  }

  private static URI appendPath(URI base, String path) {
    if (base.getRawQuery() != null || base.getRawFragment() != null) {
      throw new IllegalArgumentException("Expected a catalogue base URL without query or fragment");
    }
    return URI.create(base.toASCIIString().replaceAll("/+$", "") + "/" + path);
  }

  private static Document fetch(URI uri, StacAccess access) throws IOException {
    return new Document(uri, CatalogueHttp.jsonStac(uri, null, access));
  }

  private StacCatalog(Document entry, Geometry geometry, StacAccess access) throws Exception {
    landing = new Page(entry.uri(), null);
    document = entry.json();
    this.access = access;
    var scale = geometry == null ? null : Scale.create(geometry);
    var space = scale == null ? null : scale.getSpace();
    bounds = space == null || space.getEnvelope() == null ? null :
        Geotools.checkEnvelope(space.getEnvelope()).transform(DefaultGeographicCRS.WGS84, true);
    var time = scale == null ? null : scale.getTime();
    start = time == null || time.getStart() == null ? null : Instant.ofEpochMilli(time.getStart().getMilliseconds());
    end = time == null || time.getEnd() == null ? null : Instant.ofEpochMilli(time.getEnd().getMilliseconds());
  }

  List<Resource> resources(String collectionId, Pattern regex) throws Exception {
    return resources(collectionId, regex, null);
  }

  List<Resource> resources(String collectionId, Pattern regex, String namespace) throws Exception {
    var ret = new ArrayList<Resource>();
    var names = new HashSet<String>();
    for (var entry : collections(new Document(landing.uri(), document), access)) {
      if (collectionId != null && !collectionId.equals(entry.json().path("id").asText())) continue;
      for (var resource : new StacCatalog(entry, null, access).collectionResources(regex, namespace)) {
        if (!names.add(resource.getLocalName())) throw new IOException("Duplicate STAC import name: " + resource.getLocalName());
        ret.add(resource);
      }
    }
    if (ret.isEmpty() && collectionId != null) throw new IOException("STAC collection not found: " + collectionId);
    return ret;
  }

  private static List<Document> collections(Document start, StacAccess access) throws IOException {
    var queue = new ArrayDeque<Document>();
    var seen = new HashSet<URI>();
    var result = new LinkedHashMap<URI, Document>();
    queue.add(start);
    seen.add(start.uri());
    while (!queue.isEmpty()) {
      Document entry = queue.removeFirst();
      JsonNode json = entry.json();
      if ("Collection".equals(json.path("type").asText()) || "Feature".equals(json.path("type").asText())) {
        result.putIfAbsent(entry.base(), entry);
        continue;
      }
      for (var collection : json.path("collections")) {
        String id = collection.path("id").asText();
        if (id.isBlank()) throw new IOException("STAC collection lacks an ID");
        var self = link(collection, "self");
        var uri = self == null ? childUri(entry.base(), id) : entry.base().resolve(self.path("href").asText());
        if (!result.containsKey(uri)) result.put(uri, fetch(uri, access));
      }
      for (var l : json.path("links")) {
        String rel = l.path("rel").asText();
        if (!Set.of("child", "data", "collections", "next").contains(rel)) continue;
        var uri = entry.base().resolve(l.path("href").asText());
        if (seen.add(uri)) {
          if (seen.size() > 1000) throw new IOException("STAC collection discovery exceeds page budget");
          queue.add(fetch(uri, access));
        }
      }
    }
    if (result.isEmpty()) result.put(start.uri(), start);
    return List.copyOf(result.values());
  }

  private List<Resource> collectionResources(Pattern regex, String namespace) throws Exception {
    var direct = new TreeMap<String, Artifact.Type>();
    var itemTypes = new TreeMap<String, Artifact.Type>();
    var directClasses = new HashMap<String, StacClassification>();
    var itemClasses = new HashMap<String, StacClassification>();
    if ("Collection".equals(document.path("type").asText())) {
      addTypes(direct, directClasses, document.path("assets"), regex);
      addTypes(itemTypes, itemClasses, document.path("item_assets"), regex);
    }
    var sampled = items(null, 32);
    for (var item : sampled) addTypes(itemTypes, itemClasses, item.json().path("assets"), regex);
    var ret = new ArrayList<Resource>();
    ret.add(resource(null, null, Artifact.Type.OBJECT, sampled.size() == 32, namespace, null));
    direct.forEach((key, type) -> ret.add(resource(key, "collection", type, false, namespace, directClasses.get(key))));
    itemTypes.forEach((key, type) -> ret.add(resource(key, direct.containsKey(key) ? "item" : null,
        type, sampled.size() == 32, namespace, itemClasses.get(key))));
    return ret;
  }

  private Resource resource(String key, String source, Artifact.Type type, boolean sampled, String namespace,
      StacClassification classification) {
    var box = document.path("extent").path("spatial").path("bbox").path(0);
    var extent = box.size() < 4 ? Geometry.create("s2") : Geometry.create("s2(1){proj=EPSG:4326,bbox=[" +
        box.get(0).asDouble()+" "+box.get(box.size()/2).asDouble()+" "+box.get(1).asDouble()+" "+box.get(box.size()/2+1).asDouble()+"]}");
    String name = document.path("id").asText("stac") + (key == null ? "-items" : "-" + key);
    if ("item".equals(source)) name += "-item";
    if (namespace != null) name = name.replaceAll("[^A-Za-z0-9._-]", "_");
    String urn = namespace == null ? Urn.UNDEFINED_URN : namespace + ":" + name;
    var builder = Resource.builder(urn)
        .withLocalName(name).withAdapterType("stac").withResourceVersion(org.integratedmodelling.klab.api.data.Version.create("1.0.0"))
        .withType(type).withParameter("collection", landing.uri().toString());
    if (key != null) builder.withParameter("asset", key);
    if (source != null) builder.withParameter("assetSource", source);
    access.retainConfiguration(builder, landing.uri());
    for (String field : List.of("title", "description", "license", "providers", "extent")) {
      var value = document.get(field);
      if (value != null) builder.withMetadata("stac." + field, value.isTextual() ? value.asText() : value.toString());
    }
    if (sampled) builder.withMetadata("stac.inventorySampleLimit", 32);
    if (classification != null && classification.metadata() != null) {
      builder.withMetadata(StacClassification.METADATA, classification.metadata());
    }
    var interval = document.path("extent").path("temporal").path("interval").path(0);
    if (type == Artifact.Type.NUMBER && !"collection".equals(source)
        && interval.size() == 2 && interval.get(0).isTextual()) {
      long from = Instant.parse(interval.get(0).asText()).toEpochMilli();
      Long to = interval.get(1).isTextual() ? Instant.parse(interval.get(1).asText()).toEpochMilli() : null;
      if (to == null || to > from)
        extent = Geometry.create("t1{ttype=physical,tstart=" + from
            + (to == null ? "" : ",tend=" + to) + "}" + extent.encode());
    }
    return builder.withGeometry(extent).build();
  }

  private static void addTypes(Map<String,Artifact.Type> types, Map<String, StacClassification> classes,
      JsonNode assets, Pattern regex) {
    for (var entry : assets.properties()) {
      var asset = entry.getValue();
      if (regex != null && !regex.matcher(entry.getKey()).matches()) continue;
      Artifact.Type type;
      try { type = classify(asset, asset.path("href").asText()); }
      catch (IllegalArgumentException unsupported) { continue; }
      var previous = types.putIfAbsent(entry.getKey(), type);
      if (previous != null && previous != type) {
        throw new IllegalArgumentException("Conflicting types for STAC asset " + entry.getKey());
      }
      if (type == Artifact.Type.NUMBER) classes.computeIfAbsent(entry.getKey(), ignored -> new StacClassification()).add(asset);
    }
  }

  StacClassification classification(Asset asset, boolean itemAsset) {
    var classification = new StacClassification();
    if (itemAsset) classification.add(document.path("item_assets").path(asset.id()));
    classification.add(asset.data());
    return classification;
  }

  Artifact.Type type(String asset) throws Exception {
    return type(new StacAssetSelection(StacAssetSelection.nonblank(asset), List.of(), null, null));
  }

  Asset collectionAsset(StacAssetSelection selection) {
    if ("item".equals(selection.source()) || !"Collection".equals(document.path("type").asText())) return null;
    var match = selection.match(document.path("assets"), true);
    return resolveAsset(match, new Document(landing.uri(), document).base());
  }

  Artifact.Type type(StacAssetSelection selection) throws Exception {
    if (selection.footprints()) return Artifact.Type.OBJECT;
    var direct = collectionAsset(selection);
    if (direct != null) {
      if (direct.type() == Artifact.Type.NUMBER) classification(direct, false);
      return direct.type();
    }
    if ("collection".equals(selection.source())) throw new IOException("STAC collection asset was not found");
    var declared = selection.match(document.path("item_assets"), false);
    if (declared != null && declared.data().hasNonNull("type")) {
      var type = classify(declared.data(), declared.data().path("href").asText());
      if (type == Artifact.Type.NUMBER) new StacClassification().add(declared.data());
      return type;
    }
    for (var item : items(i -> i.asset(selection) != null, Integer.MAX_VALUE)) {
      var found = item.asset(selection);
      if (found != null) {
        if (found.type() == Artifact.Type.NUMBER) classification(found, true);
        return found.type();
      }
    }
    String asset = selection.key() == null ? "matching the metadata selector" : "'" + selection.key() + "'";
    var catalogue = document.path("id").asText(landing.uri().getPath());
    throw new IOException("Cannot find STAC asset " + asset + " in " + catalogue);
  }

  private static JsonNode link(JsonNode node, String rel) {
    for (var link : node.path("links")) if (rel.equals(link.path("rel").asText())) return link;
    return null;
  }

  private Page search(URI base, JsonNode link, String collection) {
    URI uri = base.resolve(link.path("href").asText());
    var args = FeatureWriter.JSON.createObjectNode();
    if (!collection.isBlank()) args.putArray("collections").add(collection);
    if (bounds != null) args.putArray("bbox").add(bounds.getMinX()).add(bounds.getMinY()).add(bounds.getMaxX()).add(bounds.getMaxY());
    if (start != null || end != null) args.put("datetime", start != null && start.equals(end) ? start.toString()
        : (start == null ? ".." : start) + "/" + (end == null ? ".." : end));
    if ("POST".equalsIgnoreCase(link.path("method").asText())) return new Page(uri, args);
    var query = new LinkedHashMap<String,String>();
    if (!collection.isBlank()) query.put("collections", collection);
    if (bounds != null) query.put("bbox", bounds.getMinX()+","+bounds.getMinY()+","+bounds.getMaxX()+","+bounds.getMaxY());
    if (args.has("datetime")) query.put("datetime", args.get("datetime").asText());
    return new Page(CatalogueHttp.query(uri, query), null);
  }

  List<Item> items() throws Exception { return items(null, Integer.MAX_VALUE); }

  private List<Item> items(java.util.function.Predicate<Item> firstMatch, int limit) throws Exception {
    var queue = new ArrayDeque<Page>();
    queue.add(landing);
    var visited = new HashSet<Page>();
    var items = new LinkedHashMap<String,Item>();
    while (!queue.isEmpty()) {
      var page = queue.removeFirst();
      if (!visited.add(page)) continue;
      if (visited.size() > 10000) throw new IOException("STAC catalogue exceeds page budget");
      var node = page.equals(landing) ? document : CatalogueHttp.jsonStac(page.uri(), page.post(), access);
      var self = link(node, "self");
      URI base = self == null ? page.uri() : page.uri().resolve(self.path("href").asText());
      switch (node.path("type").asText()) {
        case "Feature" -> {
          var item = add(items, base, node);
          if (item != null && firstMatch != null && firstMatch.test(item)) return List.of(item);
        }
        case "FeatureCollection" -> {
          for (var feature : FeatureWriter.features(node)) {
            var item = add(items, base, feature);
            if (item != null && firstMatch != null && firstMatch.test(item)) return List.of(item);
            if (items.size() >= limit) return List.copyOf(items.values());
          }
          var next = link(node, "next");
          if (next != null) {
            var post = "POST".equalsIgnoreCase(next.path("method").asText()) ? next.path("body") : null;
            if (post != null && next.path("merge").asBoolean() && page.post() instanceof ObjectNode previous)
              post = previous.deepCopy().setAll((ObjectNode) post);
            var continuation = new Page(base.resolve(next.path("href").asText()), post);
            if (visited.contains(continuation)) throw new IOException("Repeated STAC pagination link");
            queue.add(continuation);
          }
        }
        case "Collection", "Catalog" -> {
          var search = link(node, "search");
          String collection = "Collection".equals(node.path("type").asText()) ? node.path("id").asText() : "";
          var itemsLink = link(node, "items");
          if (search != null) queue.add(search(base, search, collection));
          else if (itemsLink != null) queue.add(search(base, itemsLink, ""));
          else {
            int before = queue.size();
            for (var l : node.path("links")) {
              String rel = l.path("rel").asText();
              if (rel.equals("item") || rel.equals("child")) queue.add(new Page(base.resolve(l.path("href").asText()), null));
            }
            if (before == queue.size() && link(node, "root") != null) {
              var root = base.resolve(link(node, "root").path("href").asText());
              if (!root.equals(base)) {
                var rootNode = CatalogueHttp.jsonStac(root, null, access);
                var rootSearch = link(rootNode, "search");
                if (rootSearch != null) queue.add(search(root, rootSearch, collection));
              }
            }
          }
        }
        default -> throw new IOException("Expected a STAC catalogue, collection or item at " + base.getPath());
      }
      if (items.size() >= limit) return List.copyOf(items.values());
    }
    return items.values().stream().sorted(Comparator.comparing(Item::end, Comparator.nullsFirst(Comparator.naturalOrder()))
        .thenComparing(Item::key)).toList();
  }

  private Item add(Map<String,Item> items, URI page, JsonNode node) throws IOException {
    if (!node.hasNonNull("id")) throw new IOException("STAC item lacks an ID");
    if ("Collection".equals(document.path("type").asText()) && node.hasNonNull("collection")
        && !document.path("id").asText().equals(node.path("collection").asText())) return null;
    var self = link(node, "self");
    var item = new Item(self == null ? page : page.resolve(self.path("href").asText()), node);
    if (items.containsKey(item.key())) return null;
    if (start != null || end != null) {
      Instant from = item.start(), to = item.end();
      if (from == null || to == null || start != null && to.isBefore(start)
          || end != null && (start != null && start.equals(end) ? from.isAfter(end) : !from.isBefore(end))) return null;
    }
    if (bounds != null) {
      var bbox = node.path("bbox");
      Envelope itemBounds;
      if (bbox.size() == 4 || bbox.size() == 6) {
        int upper = bbox.size()/2;
        itemBounds = new Envelope(bbox.get(0).asDouble(), bbox.get(upper).asDouble(), bbox.get(1).asDouble(), bbox.get(upper+1).asDouble());
      } else {
        var shape = FeatureWriter.shape(node);
        if (shape == null) return null;
        itemBounds = shape.getEnvelopeInternal();
      }
      if (!bounds.intersects(itemBounds)) return null;
    }
    if (items.size() >= 100000) throw new IOException("STAC selection exceeds item budget");
    items.put(item.key(), item);
    return item;
  }
}
