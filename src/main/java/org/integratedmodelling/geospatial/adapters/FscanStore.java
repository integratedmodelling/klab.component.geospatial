package org.integratedmodelling.geospatial.adapters;

import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.scope.Scope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.Polygonal;
import org.locationtech.jts.io.WKBReader;

/** Read-only access to the active immutable revision of a provisioned PostGIS dataset. */
final class FscanStore implements AutoCloseable {
  private static final int CANDIDATE_LIMIT = 1024;
  private static final int VERTEX_LIMIT = 1_000_000;
  private static final String FEATURE_COLUMNS = """
      SELECT source, feature_id, level, label, attributes,
        CASE WHEN ST_NPoints(geom) <= 100000 THEN ST_AsBinary(geom) END
      FROM fscan.features WHERE dataset = ? AND revision = ?
      """;
  private final Connection connection;
  private final String dataset;
  final long revision;

  record Feature(String source, String id, int level, String label, Map<?, ?> attributes, Geometry shape) {
    String key() { return source + "." + id; }
  }

  private FscanStore(Connection connection, String dataset, long revision) {
    this.connection = connection;
    this.dataset = dataset;
    this.revision = revision;
  }

  static String dataset(Resource resource) {
    String dataset = resource.getParameters().get("dataset", "");
    if (!dataset.matches("[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")) {
      throw new IllegalArgumentException("Invalid FSCAN dataset");
    }
    return dataset;
  }

  static Connection connect(Resource resource, Scope scope, String credentialParameter) throws SQLException {
    var config = resource.getParameters();
    URI endpoint;
    try {
      endpoint = URI.create(config.get("database", ""));
    } catch (IllegalArgumentException ex) {
      throw new IllegalArgumentException("Invalid FSCAN database endpoint");
    }
    if (!"postgresql".equals(endpoint.getScheme()) || endpoint.getHost() == null
        || endpoint.getUserInfo() != null || endpoint.getRawQuery() != null || endpoint.getRawFragment() != null
        || endpoint.getPort() == 0 || endpoint.getPort() > 65535
        || endpoint.getRawPath() == null || !endpoint.getRawPath().matches("/[A-Za-z0-9_][A-Za-z0-9_-]{0,62}")) {
      throw new IllegalArgumentException("Expected a PostgreSQL host and database without URL credentials or options");
    }
    String id = config.get(credentialParameter, "");
    if (id.isBlank()) throw new IllegalArgumentException("FSCAN requires a vault credential reference");
    int port = endpoint.getPort() < 0 ? 5432 : endpoint.getPort();
    String authority = endpoint.getHost() + ":" + port + endpoint.getRawPath();
    // Use the vault's HTTPS endpoint syntax to bind the database credential to its host, port and path.
    var credentials = AdapterCredentials.resolve(URI.create("https://" + authority), scope, id);
    if (credentials == null || !"basic".equals(credentials.getScheme())) {
      throw new SecurityException("FSCAN requires a username and password from the Resources vault");
    }
    String username = credentials.getParameters().get("username");
    String password = credentials.getParameters().get("password");
    if (username == null || username.isBlank() || password == null || password.isEmpty()) {
      throw new SecurityException("Incomplete FSCAN database credential");
    }

    boolean loopback = config.get("loopbackWithoutTls", false);
    if (loopback && !List.of("127.0.0.1", "[::1]").contains(endpoint.getHost())) {
      throw new IllegalArgumentException("FSCAN allows unencrypted connections only to a literal loopback address");
    }
    var properties = new Properties();
    properties.setProperty("user", username);
    properties.setProperty("password", password);
    properties.setProperty("sslmode", loopback ? "disable" : "verify-full");
    properties.setProperty("connectTimeout", "5");
    properties.setProperty("socketTimeout", "35");
    return new org.postgresql.Driver().connect("jdbc:postgresql://" + authority, properties);
  }

  static FscanStore open(Resource resource, Scope scope) throws SQLException {
    String dataset = dataset(resource);
    Long pinned = resource.getParameters().get(FscanIndex.REVISION, Long.class);
    var db = connect(resource, scope, "credentialId");
    try {
      db.setReadOnly(true);
      db.setAutoCommit(false);
      db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
      if (pinned != null) return new FscanStore(db, dataset, pinned);
      try (var row = prepare(db, "SELECT revision FROM fscan.active_datasets WHERE dataset = ?", dataset);
           var result = row.executeQuery()) {
        if (!result.next()) throw new IllegalArgumentException("FSCAN dataset has no active revision");
        return new FscanStore(db, dataset, result.getLong(1));
      }
    } catch (SQLException | RuntimeException failure) {
      try { db.close(); } catch (SQLException close) { failure.addSuppressed(close); }
      throw failure;
    }
  }

  boolean hasFeatures() throws SQLException {
    try (var statement = prepare(connection, "SELECT 1 FROM fscan.features WHERE dataset = ? AND revision = ? LIMIT 1",
             dataset, revision);
         var rows = statement.executeQuery()) {
      return rows.next();
    }
  }

  Integer finerLevel(int level) throws SQLException {
    try (var statement = prepare(connection,
             "SELECT MIN(level) FROM fscan.features WHERE dataset = ? AND revision = ? AND level > ?",
             dataset, revision, level);
         var rows = statement.executeQuery()) {
      rows.next();
      return rows.getObject(1, Integer.class);
    }
  }

  List<Feature> byId(String source, String id) throws Exception {
    return features("AND source = ? AND feature_id = ?", source, id);
  }

  List<Feature> atLevel(String envelope, int level) throws Exception {
    return features("AND geom && CAST(? AS geometry) AND level = ?", envelope, level);
  }

  List<Feature> atRank(String envelope, int rank) throws Exception {
    return features("AND geom && CAST(? AS geometry) AND scale_rank BETWEEN ? AND ?", envelope, rank - 1, rank + 2);
  }

  private List<Feature> features(String predicate, Object... filters) throws Exception {
    var features = new ArrayList<Feature>();
    int vertices = 0;
    List<Object> args = new ArrayList<>(List.of(dataset, revision));
    args.addAll(List.of(filters));
    try (var statement = prepare(connection, FEATURE_COLUMNS + predicate
             + " ORDER BY source, feature_id LIMIT " + (CANDIDATE_LIMIT + 1), args.toArray());
         var rows = statement.executeQuery()) {
      var reader = new WKBReader();
      while (rows.next()) {
        byte[] wkb = rows.getBytes(6);
        if (features.size() == CANDIDATE_LIMIT || wkb == null) {
          throw new IllegalArgumentException("FSCAN query exceeded its candidate or geometry limit");
        }
        var shape = reader.read(wkb);
        vertices += shape.getNumPoints();
        if (vertices > VERTEX_LIMIT) throw new IllegalArgumentException("FSCAN query exceeded its vertex limit");
        if (!(shape instanceof Polygonal) || shape.isEmpty() || !shape.isValid()) {
          throw new IllegalArgumentException("FSCAN dataset contains an invalid polygon");
        }
        var attributes = FeatureWriter.JSON.readValue(rows.getString(5), Map.class);
        features.add(new Feature(rows.getString(1), rows.getString(2), rows.getInt(3), rows.getString(4), attributes, shape));
      }
    }
    return features;
  }

  static PreparedStatement prepare(Connection db, String sql, Object... arguments) throws SQLException {
    var statement = db.prepareStatement(sql);
    try {
      statement.setQueryTimeout(30);
      statement.setFetchSize(32);
      for (int i = 0; i < arguments.length; i++) statement.setObject(i + 1, arguments[i]);
      return statement;
    } catch (SQLException failure) {
      try { statement.close(); } catch (SQLException close) { failure.addSuppressed(close); }
      throw failure;
    }
  }

  @Override
  public void close() throws SQLException { connection.close(); }
}
