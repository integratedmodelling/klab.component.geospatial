package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.*;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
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
      var entries = json.path("assets").fields();
      while (entries.hasNext()) {
        var entry = entries.next();
        var value = entry.getValue();
        int band = -1;
        if (!entry.getKey().equals(requested)) {
          var bands = value.has("bands") ? value.path("bands") : value.path("eo:bands");
          for (int i = 0; i < bands.size(); i++)
            if (requested.equals(bands.get(i).path("name").asText())) { band = i; break; }
          if (band < 0) continue;
        }
        var href = value.path("href").asText();
        if (href.isBlank()) throw new IllegalArgumentException("Asset has no href: " + requested);
        return new Asset(entry.getKey(), base.resolve(href), value, band, this);
      }
      return null;
    }
  }

  record Asset(String id, URI uri, JsonNode data, int band, Item item) {
    Artifact.Type type() { return classify(data, uri.getPath()); }
  }

  static Artifact.Type classify(JsonNode asset, String path) {
    var roles = asset.path("roles");
    if (roles.isArray() && !roles.isEmpty()) {
      var presentationOnly = true;
      for (var role : roles) {
        if (!Set.of("thumbnail", "overview", "metadata").contains(role.asText())) presentationOnly = false;
      }
      if (presentationOnly) throw new IllegalArgumentException("STAC asset has presentation or metadata roles only");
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
  private final Page landing;
  private final JsonNode document;
  private final Envelope bounds;
  private final Instant start, end;

  StacCatalog(String url, Geometry geometry) throws Exception {
    landing = new Page(URI.create(url), null);
    document = CatalogueHttp.json(landing.uri(), null);
    var scale = geometry == null ? null : Scale.create(geometry);
    var space = scale == null ? null : scale.getSpace();
    bounds = space == null || space.getEnvelope() == null ? null :
        Geotools.checkEnvelope(space.getEnvelope()).transform(DefaultGeographicCRS.WGS84, true);
    var time = scale == null ? null : scale.getTime();
    start = time == null || time.getStart() == null ? null : Instant.ofEpochMilli(time.getStart().getMilliseconds());
    end = time == null || time.getEnd() == null ? null : Instant.ofEpochMilli(time.getEnd().getMilliseconds());
  }

  List<org.integratedmodelling.klab.api.knowledge.Resource> resources() throws Exception {
    var types = new LinkedHashMap<String,Artifact.Type>();
    var fields = document.path("item_assets").fields();
    while (fields.hasNext()) {
      var field = fields.next();
      addType(types, field.getKey(), field.getValue());
    }
    if (types.isEmpty()) for (var item : items()) {
      var assets = item.json().path("assets").fields();
      while (assets.hasNext()) {
        var entry = assets.next();
        addType(types, entry.getKey(), entry.getValue());
      }
    }
    var ret = new ArrayList<org.integratedmodelling.klab.api.knowledge.Resource>();
    types.put("", Artifact.Type.OBJECT);
    var box = document.path("extent").path("spatial").path("bbox").path(0);
    var extent = box.size() < 4 ? Geometry.create("s2") : Geometry.create("s2(1){proj=EPSG:4326,bbox=[" +
        box.get(0).asDouble()+" "+box.get(box.size()/2).asDouble()+" "+box.get(1).asDouble()+" "+box.get(box.size()/2+1).asDouble()+"]}");
    for (var entry : types.entrySet()) {
      String name = document.path("id").asText("stac") + (entry.getKey().isEmpty() ? "-items" : "-" + entry.getKey());
      var builder = org.integratedmodelling.klab.api.knowledge.Resource.builder(org.integratedmodelling.klab.api.knowledge.Urn.UNDEFINED_URN)
          .withLocalName(name).withAdapterType("stac").withResourceVersion(org.integratedmodelling.klab.api.data.Version.create("1.0.0"))
          .withType(entry.getValue()).withParameter("collection", landing.uri().toString());
      if (!entry.getKey().isEmpty()) builder.withParameter("asset", entry.getKey());
      ret.add(builder.withGeometry(extent).build());
    }
    return ret;
  }

  private static void addType(Map<String,Artifact.Type> types, String key, JsonNode asset) {
    try { types.putIfAbsent(key, classify(asset, asset.path("href").asText())); }
    catch (IllegalArgumentException unsupported) { /* Only offer assets with a supported spatial representation. */ }
  }

  Artifact.Type type(String asset) throws Exception {
    if (asset == null || asset.isBlank()) return Artifact.Type.OBJECT;
    var declared = document.path("item_assets").get(asset);
    if (declared != null && declared.hasNonNull("type")) return classify(declared, declared.path("href").asText());
    for (var item : items(item -> item.asset(asset) != null)) {
      var found = item.asset(asset);
      if (found != null) return found.type();
    }
    throw new IOException("Cannot determine type of absent STAC asset " + asset);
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

  List<Item> items() throws Exception { return items(null); }

  private List<Item> items(java.util.function.Predicate<Item> firstMatch) throws Exception {
    var queue = new ArrayDeque<Page>();
    queue.add(landing);
    var visited = new HashSet<Page>();
    var items = new LinkedHashMap<String,Item>();
    while (!queue.isEmpty()) {
      var page = queue.removeFirst();
      if (!visited.add(page)) continue;
      if (visited.size() > 10000) throw new IOException("STAC catalogue exceeds page budget");
      var node = page.equals(landing) ? document : CatalogueHttp.json(page.uri(), page.post());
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
                var rootNode = CatalogueHttp.json(root, null);
                var rootSearch = link(rootNode, "search");
                if (rootSearch != null) queue.add(search(root, rootSearch, collection));
              }
            }
          }
        }
        default -> throw new IOException("Expected a STAC catalogue, collection or item at " + base.getPath());
      }
    }
    return items.values().stream().sorted(Comparator.comparing(Item::end, Comparator.nullsFirst(Comparator.naturalOrder()))
        .thenComparing(Item::key)).toList();
  }

  private Item add(Map<String,Item> items, URI page, JsonNode node) throws IOException {
    if (!node.hasNonNull("id")) throw new IOException("STAC item lacks an ID");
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
