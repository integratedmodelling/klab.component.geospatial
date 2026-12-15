package org.integratedmodelling.geospatial.adapters;

import java.io.IOException;
import java.nio.charset.Charset;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.geotools.api.feature.simple.SimpleFeature;
import org.geotools.data.shapefile.ShapefileDataStore;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.scope.Scope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.io.WKBWriter;

/** Builds immutable indexed revisions. The Resources catalog publishes the selected revision. */
final class FscanIndex {
  static final String REVISION = "fscan.indexRevision";
  static final String BUNDLE = "fscan.bundle";
  private static final String INSERT = """
      INSERT INTO fscan.features (dataset, revision, source, feature_id, level, label, attributes, geom)
      VALUES (?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ST_GeomFromWKB(?, 4326))
      """;
  private static final int BATCH_SIZE = 64;
  private static final int FEATURE_LIMIT = 500_000;
  private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}");
  private FscanIndex() {}

  record Index(long revision, int count) {}

  static Index load(Resource resource, List<FscanBundle.Source> sources, Scope scope) throws Exception {
    String dataset = FscanStore.dataset(resource);
    try (var db = FscanStore.connect(resource, scope, "writerCredentialId")) {
      db.setAutoCommit(false);
      try {
        try (var lock = FscanStore.prepare(db, "SELECT pg_advisory_xact_lock(hashtextextended(?, 0))",
            "klab:fscan:" + dataset)) {
          lock.execute();
        }
        long revision;
        try (var statement = FscanStore.prepare(db,
                "SELECT coalesce(max(revision), 0) + 1 FROM fscan.revisions WHERE dataset = ?", dataset);
             var rows = statement.executeQuery()) {
          rows.next();
          revision = rows.getLong(1);
        }
        try (var statement = FscanStore.prepare(db,
            "INSERT INTO fscan.revisions (dataset, revision) VALUES (?, ?)", dataset, revision)) {
          statement.executeUpdate();
        }
        int count = 0;
        try (var insert = FscanStore.prepare(db, INSERT)) {
          insert.setString(1, dataset);
          insert.setLong(2, revision);
          for (var source : sources) count += loadSource(source, insert, FEATURE_LIMIT - count);
        }
        FscanBundle.checkInterrupted();
        db.commit();
        return new Index(revision, count);
      } catch (Exception failure) {
        try { db.rollback(); } catch (SQLException rollback) { failure.addSuppressed(rollback); }
        throw failure;
      }
    }
  }

  private static int loadSource(FscanBundle.Source source, PreparedStatement insert, int remaining) throws Exception {
    var store = new ShapefileDataStore(source.path().toUri().toURL());
    try {
      if (!source.charset().isEmpty()) store.setCharset(Charset.forName(source.charset()));
      var features = store.getFeatureSource();
      var schema = features.getSchema();
      var inputCrs = source.crs().isEmpty() ? schema.getCoordinateReferenceSystem() : CRS.decode(source.crs(), true);
      if (inputCrs == null) throw new IllegalArgumentException("Unrecognized CRS for FSCAN source " + source.key());
      var transform = CRS.findMathTransform(inputCrs, CRS.decode("EPSG:4326", true));
      var writer = new WKBWriter(2);
      int count = 0;
      int pending = 0;
      try (var rows = features.getFeatures().features()) {
        while (rows.hasNext()) {
          FscanBundle.checkInterrupted();
          if (++count > remaining) throw new IllegalArgumentException("FSCAN index exceeded its feature limit");
          var row = rows.next();
          var id = featureId(row, source.id());
          var attributes = attributes(row);
          String label = label(source, attributes, id);
          Geometry polygon = geometry(row, transform, source.key(), id);
          var json = FeatureWriter.JSON.writeValueAsString(attributes);
          if (json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 65_536) {
            throw new IllegalArgumentException("FSCAN feature attributes exceed the size limit");
          }
          insert.setString(3, source.key());
          insert.setString(4, id);
          insert.setInt(5, source.level());
          insert.setString(6, label);
          insert.setString(7, json);
          insert.setBytes(8, writer.write(polygon));
          insert.addBatch();
          if (++pending == BATCH_SIZE) {
            insert.executeBatch();
            pending = 0;
          }
        }
      }
      if (count == 0) throw new IllegalArgumentException("FSCAN source " + source.key() + " contains no features");
      if (pending > 0) insert.executeBatch();
      return count;
    } catch (SQLException failure) {
      throw new IOException("PostGIS rejected FSCAN source " + source.key() + " (SQL state " + failure.getSQLState() + ")", failure);
    } finally {
      store.dispose();
    }
  }

  private static String featureId(SimpleFeature feature, String field) {
    Object value = field.isEmpty() ? feature.getID().substring(feature.getID().lastIndexOf('.') + 1)
        : feature.getAttribute(field);
    String id = value == null ? "" : value.toString().strip();
    if (!id.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")) {
      throw new IllegalArgumentException("An FSCAN feature has a missing or invalid stable ID");
    }
    return id;
  }

  private static Map<String, Object> attributes(SimpleFeature feature) {
    Map<String, Object> values = new LinkedHashMap<>();
    for (var descriptor : feature.getFeatureType().getAttributeDescriptors()) {
      if (descriptor instanceof org.geotools.api.feature.type.GeometryDescriptor) continue;
      String name = descriptor.getLocalName();
      Object value = feature.getAttribute(name);
      if (value instanceof Date date) value = Instant.ofEpochMilli(date.getTime()).toString();
      if (value instanceof Number || value instanceof Boolean || value instanceof String) values.put(name, value);
    }
    return values;
  }

  private static String label(FscanBundle.Source source, Map<String, Object> properties, String id) {
    String expression = source.label();
    String value;
    if (expression.contains("${")) {
      var matcher = PLACEHOLDER.matcher(expression);
      value = matcher.replaceAll(match -> {
        String field = match.group(1);
        Object replacement = switch (field) {
          case "ID" -> id;
          case "LEVEL" -> source.level();
          default -> properties.get(field);
        };
        if (replacement == null) throw new IllegalArgumentException("Unknown FSCAN label field " + field);
        return Matcher.quoteReplacement(replacement.toString());
      });
      if (value.contains("${")) throw new IllegalArgumentException("Invalid FSCAN label template");
    } else {
      value = java.util.Objects.toString(properties.get(expression), id);
    }
    value = value.strip();
    if (value.isEmpty()) return id;
    if (value.length() > 512) throw new IllegalArgumentException("FSCAN feature label exceeds 512 characters");
    return value;
  }

  private static Geometry geometry(SimpleFeature row, org.geotools.api.referencing.operation.MathTransform transform,
      String source, String id) throws Exception {
    if (!(row.getDefaultGeometry() instanceof Geometry geometry)
        || !(geometry instanceof Polygon || geometry instanceof MultiPolygon)
        || geometry.isEmpty() || geometry.getNumPoints() > 100_000 || !geometry.isValid()) {
      throw new IllegalArgumentException("Invalid polygon in FSCAN source " + source + ", feature " + id);
    }
    var transformed = JTS.transform(geometry, transform);
    if (transformed instanceof Polygon polygon) return polygon.getFactory().createMultiPolygon(new Polygon[]{polygon});
    return transformed;
  }
}
