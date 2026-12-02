package org.integratedmodelling.geospatial.library;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import org.geotools.api.referencing.crs.ProjectedCRS;
import org.geotools.data.collection.ListFeatureCollection;
import org.geotools.data.simple.SimpleFeatureCollection;
import org.geotools.data.store.ReprojectingFeatureCollection;
import org.geotools.feature.simple.SimpleFeatureBuilder;
import org.geotools.feature.simple.SimpleFeatureTypeBuilder;
import org.geotools.referencing.CRS;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.hortonmachine.gears.modules.v.vectoroperations.OmsBuffer;
import org.integratedmodelling.klab.api.actors.RuntimeAgent;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.locationtech.jts.geom.Geometry;

/** Conversion between Runtime members and the feature collection accepted by HM vector modules. */
final class HMFeatures {
  private HMFeatures() {}

  static SimpleFeatureCollection members(List<Observation> members, ContextScope scope, RuntimeAgent.Scope caller) {
    var schema = new SimpleFeatureTypeBuilder();
    schema.setName("members");
    schema.setCRS(DefaultGeographicCRS.WGS84);
    schema.add("geometry", Geometry.class);
    schema.add("memberId", Long.class);
    schema.add("urn", String.class);
    schema.add("name", String.class);
    schema.add("observable", String.class);
    schema.add("metadata", Map.class);
    var type = schema.buildFeatureType();
    var features = new ListFeatureCollection(type);
    var seen = new HashSet<String>();
    var missing = new ArrayList<String>();
    long vertices = 0;
    for (Observation member : members) {
      if (caller.isDone() || Thread.currentThread().isInterrupted()) throw new CancellationException();
      String id = member.getUrn() != null ? member.getUrn() : Long.toString(member.getId());
      if (!seen.add(id)) continue;
      check(seen.size(), vertices);
      Geometry shape = GeodataIO.geometry(member);
      if (shape == null || shape.isEmpty()) {
        missing.add(id);
        continue;
      }
      vertices += shape.getNumPoints();
      check(seen.size(), vertices);
      var builder = new SimpleFeatureBuilder(type);
      builder.add(shape.copy());
      builder.add(member.getId());
      builder.add(member.getUrn());
      builder.add(member.getName());
      builder.add(member.getObservable().getUrn());
      builder.add(new LinkedHashMap<>(member.getMetadata()));
      features.add(builder.buildFeature(id));
    }
    if (!missing.isEmpty()) {
      String message = missing.size() + " members have no spatial geometry: " + missing.subList(0, Math.min(20, missing.size()));
      if (features.isEmpty()) throw new IllegalArgumentException(message);
      scope.warn(message);
    }
    return features;
  }

  private static void check(int count, long vertices) {
    if (count > Integer.getInteger("klab.hm.maxFeatures", 100000)
        || vertices > Long.getLong("klab.hm.maxVertices", 2000000L))
      throw new IllegalArgumentException("Feature snapshot exceeds the feature or vertex budget");
  }

  static SimpleFeatureCollection bounded(SimpleFeatureCollection input) {
    if (input == null || input.getSchema() == null || input.getSchema().getCoordinateReferenceSystem() == null)
      throw new IllegalArgumentException("Expected a feature collection with a CRS");
    var snapshot = new ListFeatureCollection(input.getSchema());
    long vertices = 0;
    try (var it = input.features()) {
      while (it.hasNext()) {
        var feature = it.next();
        if (feature.getDefaultGeometry() instanceof Geometry g) vertices += g.getNumPoints();
        check(snapshot.size() + 1, vertices);
        snapshot.add(feature);
      }
    }
    return snapshot;
  }

  static SimpleFeatureCollection buffer(SimpleFeatureCollection input, double metres, String crs, HMOperation monitor)
      throws Exception {
    if (!Double.isFinite(metres)) throw new IllegalArgumentException("Expected a finite distance in metres");
    var original = input.getSchema().getCoordinateReferenceSystem();
    var working = original;
    if (crs != null && !crs.isBlank()) working = CRS.decode(crs, true);
    else if (!(original instanceof ProjectedCRS)) {
      if (input.isEmpty()) working = CRS.decode("EPSG:3857", true);
      else {
        var bounds = input.getBounds().transform(DefaultGeographicCRS.WGS84, true);
        if (bounds.getWidth() > 6 || bounds.getHeight() > 12 || bounds.getMinY() < -80 || bounds.getMaxY() > 84)
          throw new IllegalArgumentException("Supply a projected workingCrs for a wide or polar collection");
        int zone = Math.max(1, Math.min(60, (int) Math.floor((bounds.getMedian(0) + 180) / 6) + 1));
        working = CRS.decode("EPSG:" + ((bounds.getMedian(1) >= 0 ? 32600 : 32700) + zone), true);
      }
    }
    if (!(working instanceof ProjectedCRS)) throw new IllegalArgumentException("Buffer workingCrs must be projected");
    var axis = working.getCoordinateSystem().getAxis(0).getUnit();
    var scale = org.geotools.measure.Units.getConverterToAny(tech.units.indriya.unit.Units.METRE, axis);
    var model = new OmsBuffer();
    model.pm = monitor;
    boolean transform = !CRS.equalsIgnoreMetadata(original, working);
    var projected = transform ? new ReprojectingFeatureCollection(input, working) : input;
    // OmsBuffer generates new feature IDs. Carry each ID as an attribute through its geometry substitution.
    String idField = "_hm_source_id";
    while (projected.getSchema().getDescriptor(idField) != null) idField += "_";
    var keyedType = new SimpleFeatureTypeBuilder();
    keyedType.init(projected.getSchema());
    keyedType.add(idField, String.class);
    var keyed = new ListFeatureCollection(keyedType.buildFeatureType());
    try (var it = projected.features()) {
      while (it.hasNext()) {
        monitor.check();
        var feature = it.next();
        var fb = new SimpleFeatureBuilder(keyed.getSchema());
        fb.addAll(feature.getAttributes());
        fb.add(feature.getID());
        keyed.add(fb.buildFeature(feature.getID()));
      }
    }
    model.inMap = keyed;
    model.pBuffer = scale.convert(metres);
    model.process();
    monitor.check();
    var type = new SimpleFeatureTypeBuilder();
    type.init(model.outMap.getSchema());
    type.remove(idField);
    var output = new ListFeatureCollection(type.buildFeatureType());
    try (var it = model.outMap.features()) {
      while (it.hasNext()) {
        var feature = it.next();
        var fb = new SimpleFeatureBuilder(output.getSchema());
        for (var field : output.getSchema().getAttributeDescriptors())
          fb.set(field.getLocalName(), feature.getAttribute(field.getName()));
        output.add(fb.buildFeature((String) feature.getAttribute(idField)));
      }
    }
    return transform ? new ReprojectingFeatureCollection(output, original) : output;
  }
}
