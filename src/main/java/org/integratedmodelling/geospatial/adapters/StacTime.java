package org.integratedmodelling.geospatial.adapters;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import org.integratedmodelling.common.knowledge.ResourceGeometry;
import org.integratedmodelling.common.knowledge.ResourceTime;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.scope.UserScope;

/** Probe only metadata. A binding is a date and digest, never an asset URL or credential. */
final class StacTime {
  private StacTime() {}
  private record Key(Object user, String context, String transaction, String urn, long revision, String token) {}
  private static final Cache<Key, List<StacCatalog.Item>> selected = CacheBuilder.newBuilder()
      .maximumSize(2048).expireAfterWrite(Duration.ofMinutes(5)).build();

  private static Key key(Resource resource, Scope scope, String token) {
    var user = scope instanceof UserScope u ? u.getUser() : null;
    var context = scope instanceof ContextScope c ? c : null;
    return new Key(user == null ? scope : user, context == null ? null : context.getId(),
        context == null ? null : context.getTransactionId(), resource.getUrn(), resource.getTimestamp(), token);
  }

  private static String reference(Resource resource, long date, List<StacCatalog.Item> items,
                                  StacAssetSelection selection) throws Exception {
    var digest = MessageDigest.getInstance("SHA-256");
    digest.update(resource.getUrn().getBytes(StandardCharsets.UTF_8));
    for (var item : items) {
      var asset = item.asset(selection);
      var identity = List.of(item.key(), item.start().toString(), item.end().toString(),
          asset.id(), asset.uri().getPath(), item.json().path("properties").path("updated").asText(),
          asset.data().path("file:checksum").asText());
      digest.update(FeatureWriter.JSON.writeValueAsBytes(identity));
    }
    return date + "." + HexFormat.of().formatHex(digest.digest());
  }

  private static long duration(Resource resource) {
    String value = resource.getParameters().get("sampleDuration", String.class);
    if (value == null || value.isBlank()) return 0;
    long ms = Duration.parse(value).toMillis();
    if (ms <= 0) throw new IllegalArgumentException("Sample duration must be positive");
    return ms;
  }

  private static boolean matches(StacCatalog.Item item, StacAssetSelection selection, Resource resource) {
    var asset = item.asset(selection);
    if (asset == null || item.start() == null || item.end() == null) return false;
    var bands = asset.data().path("raster:bands");
    if (!bands.isArray()) bands = asset.data().path("bands");
    var override = Urn.of(resource.getUrn()).getParameters().get("band");
    int band = override == null ? resource.getParameters().get("band", Math.max(asset.band(), 0))
        : Integer.parseInt(override.toString());
    return band >= 0 && (!bands.isArray() || band < bands.size());
  }

  static Resource select(Resource resource, Geometry geometry, Scope scope, StacAssetSelection selection)
      throws Exception {
    var source = ResourceGeometry.timeline(resource.getGeometry());
    var target = ResourceGeometry.declaration(Geometry.forTransport(geometry));
    if (target == null || source.start() == null || target.start() == null || target.end() == null) return resource;
    var catalog = StacCatalog.open(resource, geometry, scope);
    if (catalog.collectionAsset(selection) != null) return resource;
    boolean logical = source.logical() && !target.requiresPhysical();
    long duration = duration(resource);
    if (logical) catalog.includePredecessors(source.start());
    else if (duration > 0) catalog.includePredecessors(Math.subtractExact(target.start(), duration));
    long limit = source.end() == null ? target.end() : Math.min(source.end(), target.end());
    var dates = new TreeMap<Long, List<StacCatalog.Item>>();
    for (var item : catalog.items()) {
      if (!matches(item, selection, resource)) continue;
      long date = item.start().toEpochMilli();
      if (date < source.start() || date > limit) continue;
      dates.computeIfAbsent(date, ignored -> new ArrayList<>()).add(item);
    }
    var windows = new ArrayList<ResourceTime.Span>();
    for (var entry : dates.entrySet()) {
      long date = entry.getKey();
      var items = entry.getValue();
      if (!catalog.covers(items)) continue;
      long end = limit;
      if (!logical) {
        for (var item : items) {
          long until = item.end().toEpochMilli();
          if (until == date) until = Math.addExact(date, duration);
          end = Math.min(end, until);
        }
      }
      long start = Math.max(date, target.start());
      if (end < start || end == start && (!target.start().equals(target.end())
          || !logical && date < start && items.stream().anyMatch(i -> {
            long until = i.end().toEpochMilli();
            return (until == date ? Math.addExact(date, duration) : until) <= start;
          }))) continue;
      // A newer complete tile set supersedes the older state. Keep gaps between products.
      if (!windows.isEmpty() && windows.getLast().end() > start) {
        var older = windows.removeLast();
        if (older.start() < start) windows.add(older.clip(older.start(), start));
      }
      String token = reference(resource, date, items, selection) + "." + catalog.selectionBounds();
      selected.put(key(resource, scope, token), List.copyOf(items));
      windows.add(new ResourceTime.Span(start, end, date, token));
    }
    ResourceTime.publish(resource, windows);
    if (windows.size() == 1) resource.getMetadata().put(ResourceTime.BINDING, windows.getFirst().token());
    return resource;
  }

  static List<StacCatalog.Item> bound(StacCatalog catalog, Resource resource,
      StacAssetSelection selection, Scope scope, String token) throws Exception {
    if (!token.matches("-?[0-9]{1,19}[.][0-9a-f]{64}[.](all|[0-9a-f]{64})")) throw new IOException("Invalid STAC binding");
    long date = Long.parseLong(token.substring(0, token.indexOf('.')));
    return selected.get(key(resource, scope, token), () -> {
      catalog.restoreBounds(token.substring(token.lastIndexOf('.') + 1));
      catalog.includePredecessors(date);
      var items = catalog.items().stream().filter(i -> matches(i, selection, resource)
          && i.start().toEpochMilli() == date).toList();
      if (items.isEmpty() || !(reference(resource, date, items, selection) + "." + catalog.selectionBounds()).equals(token))
        throw new IOException("STAC selection changed. Resolve again.");
      return items;
    });
  }
}
