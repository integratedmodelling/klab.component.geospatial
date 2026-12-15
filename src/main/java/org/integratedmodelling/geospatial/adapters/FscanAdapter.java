package org.integratedmodelling.geospatial.adapters;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Metadata;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.scale.space.Projection;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.resources.adapters.Parameter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.runtime.scale.space.ShapeImpl;
import org.integratedmodelling.klab.utilities.Utils;
import org.locationtech.jts.geom.util.PolygonExtracter;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;
import org.locationtech.jts.simplify.TopologyPreservingSimplifier;

/** Scale-aware polygon resources backed by a versioned PostGIS boundary dataset. */
@ResourceAdapter(name = "fscan", type = Artifact.Type.OBJECT, version = Version.CURRENT, embeddable = false,
    parameters = {
        @Parameter(name = "database", type = Artifact.Type.URL, description = "PostgreSQL database endpoint"),
        @Parameter(name = "dataset", type = Artifact.Type.TEXT, description = "Provisioned FSCAN dataset key"),
        @Parameter(name = "credentialId", type = Artifact.Type.TEXT, description = "Resources vault credential ID or name"),
        @Parameter(name = "writerCredentialId", type = Artifact.Type.TEXT, optional = true, description = "Resources vault credential for index staging"),
        @Parameter(name = "loopbackWithoutTls", type = Artifact.Type.BOOLEAN, optional = true, description = "Allow cleartext only to a literal loopback address"),
        @Parameter(name = "mode", type = Artifact.Type.TEXT, optional = true, urnParameter = true, enumValues = {"best", "coverage"}, description = "Scale-dependent selection mode"),
        @Parameter(name = "id", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Stable source.featureId"),
        @Parameter(name = "level", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Explicit dataset level"),
        @Parameter(name = "levelPolicy", type = Artifact.Type.TEXT, optional = true, urnParameter = true, enumValues = {"selected", "finer"}, description = "Coverage level relative to the best fit"),
        @Parameter(name = "min", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Minimum fraction of a candidate within the request"),
        @Parameter(name = "buffer", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Outward buffer in grid cell diagonals"),
        @Parameter(name = "simplify", type = Artifact.Type.BOOLEAN, optional = true, urnParameter = true, description = "Simplify to the requested grid scale"),
        @Parameter(name = "intersect", type = Artifact.Type.BOOLEAN, optional = true, urnParameter = true, description = "Clip results to the request geometry")
    })
public class FscanAdapter {
  private static final Set<String> OPTIONS = Set.of("mode", "id", "level", "levelPolicy", "min",
      "buffer", "simplify", "intersect", Urn.SINGLE_PARAMETER_KEY);

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource, Scope scope) {
    try (var store = FscanStore.open(resource, scope)) {
      if (!store.hasFeatures()) return Notification.error("The active FSCAN dataset is empty");
      resource.getMetadata().put("fscan.revision", store.revision);
      return Notification.info("FSCAN dataset is available", Notification.Outcome.Success);
    } catch (SQLException failure) {
      return Notification.error(databaseFailure(failure).getMessage());
    } catch (IllegalArgumentException | SecurityException failure) {
      return Notification.error(failure.getMessage());
    }
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Urn urn, Data.Builder output, Geometry geometry, Observable observable,
      Scope scope) throws Exception {
    var options = Options.parse(urn.getParameters());
    var region = geometry == null ? null : Utils.Space.getStandardizedJTSShape(geometry);
    if (region == null || region.isEmpty() || region.getDimension() != 2 || !region.isValid()
        || region.getNumPoints() > 100_000 || region.getArea() <= 0) {
      throw new IllegalArgumentException("FSCAN requires a valid polygonal request extent");
    }
    var projection = CRS.findMathTransform(CRS.decode("EPSG:4326", true), CRS.decode("EPSG:6933", true));
    var envelope = region.getEnvelope();
    var projectedBounds = JTS.transform(envelope, projection).getEnvelopeInternal();
    var space = geometry.dimension(Geometry.Dimension.Type.SPACE);
    var cells = space == null ? List.<Long>of() : space.getShape();
    double width = 0, height = 0;
    if (space != null && space.isRegular() && cells != null && cells.size() == 2
        && cells.get(0) > 0 && cells.get(1) > 0) {
      width = projectedBounds.getWidth() / cells.get(0);
      height = projectedBounds.getHeight() / cells.get(1);
    }
    double tolerance = options.simplify() ? width : 0;
    double buffer = options.buffer() * Math.hypot(width, height);

    var query = new FscanQuery(region, envelope, projection);
    List<Match> matches;
    long revision;
    try (var store = FscanStore.open(resource, scope)) {
      matches = query.select(store, options);
      revision = store.revision;
    } catch (SQLException failure) {
      throw databaseFailure(failure);
    }
    var results = new ArrayList<Match>();
    int vertices = 0;
    for (var match : matches) {
      var shape = match.shape();
      if (tolerance > 0 || buffer > 0) {
        shape = JTS.transform(shape, projection);
        if (buffer > 0) shape = shape.buffer(buffer);
        if (tolerance > 0) shape = TopologyPreservingSimplifier.simplify(shape, tolerance);
        shape = JTS.transform(shape, projection.inverse());
      }
      if (options.intersect()) shape = polygonal(intersection(shape, region));
      if (shape.isEmpty() || shape.getArea() <= 0) continue;
      vertices += shape.getNumPoints();
      if (vertices > 1_000_000) throw new IllegalArgumentException("FSCAN result exceeded its vertex limit");
      results.add(new Match(match.feature(), shape, match.score()));
    }

    var writer = new FeatureWriter(output, observable, geometry, scope, resource.getUrn());
    for (var match : results) {
      var feature = match.feature();
      Map<String, Object> metadata = new LinkedHashMap<>();
      feature.attributes().forEach((key, value) -> metadata.put((String) key, value));
      metadata.put("name", feature.label());
      metadata.put("fscan.feature_id", feature.id());
      metadata.put("fscan.collection_id", feature.source());
      metadata.put("fscan.revision", revision);
      metadata.put(Metadata.IM_MIN_SPATIAL_SCALE, feature.level());
      metadata.put("im:feature-urn", Urn.removeParameters(resource.getUrn()) + "#id=" + feature.key());
      if (match.score() != null) metadata.put("fscan.coverage_factor", match.score());
      writer.writeSelected(match.shape(), metadata, feature.source(), feature.id());
    }
  }

  private static IOException databaseFailure(SQLException failure) {
    return new IOException("FSCAN database operation failed (SQL state " + failure.getSQLState() + ")");
  }

  private static org.locationtech.jts.geom.Geometry intersection(org.locationtech.jts.geom.Geometry left,
      org.locationtech.jts.geom.Geometry right) {
    return OverlayNGRobust.overlay(left, right, OverlayNG.INTERSECTION);
  }

  private static org.locationtech.jts.geom.Geometry polygonal(org.locationtech.jts.geom.Geometry geometry) {
    if (geometry instanceof org.locationtech.jts.geom.Polygonal) return geometry;
    return geometry.getFactory().buildGeometry(PolygonExtracter.getPolygons(geometry));
  }

  private record Match(FscanStore.Feature feature, org.locationtech.jts.geom.Geometry shape, Double score) {}

  private record FscanQuery(org.locationtech.jts.geom.Geometry region, org.locationtech.jts.geom.Geometry envelope,
      org.geotools.api.referencing.operation.MathTransform projection) {
    List<Match> select(FscanStore store, Options options) throws Exception {
      if (options.id() != null) {
        String[] parts = options.id().split("\\.", 2);
        return store.byId(parts[0], parts[1]).stream()
            .map(feature -> new Match(feature, feature.shape(), null)).toList();
      }
      String bounds = "SRID=4326;" + envelope.toText();
      Integer level = options.level();
      if (level == null) {
        int rank = ShapeImpl.create(envelope, Projection.getLatLon()).getEnvelope().getScaleRank();
        double area = area(envelope);
        var best = scored(store.atRank(bounds, rank), envelope, area, 0).stream()
            .filter(match -> intersection(match.shape(), region).getArea() > 0)
            .min(Comparator.<Match>comparingDouble(Match::score).reversed()
                .thenComparingInt(match -> match.feature().level())
                .thenComparing(match -> match.feature().key())).orElse(null);
        if (best == null) return List.of();
        if (!options.coverage()) {
          return List.of(best);
        }
        level = options.finer() ? store.finerLevel(best.feature().level()) : best.feature().level();
        if (level == null) return List.of();
      }
      return scored(store.atLevel(bounds, level), region, 0, options.coverage() ? options.minimum() : 0);
    }

    private List<Match> scored(List<FscanStore.Feature> features, org.locationtech.jts.geom.Geometry target,
        double referenceArea, double minimum) throws Exception {
      var matches = new ArrayList<Match>();
      for (var feature : features) {
        var overlap = polygonal(intersection(feature.shape(), target));
        if (overlap.isEmpty()) continue;
        double denominator = referenceArea > 0 ? referenceArea : area(feature.shape());
        double ratio = Math.min(1, area(overlap) / denominator);
        if (ratio > 0 && ratio >= minimum) matches.add(new Match(feature, feature.shape(), ratio));
      }
      return matches;
    }

    private double area(org.locationtech.jts.geom.Geometry shape) throws Exception {
      return JTS.transform(shape, projection).getArea();
    }
  }

  private record Options(String id, Integer level, boolean coverage, boolean finer, double minimum,
      int buffer, boolean simplify, boolean intersect) {
    static Options parse(Map<String, String> parameters) {
      if (!OPTIONS.containsAll(parameters.keySet())) throw new IllegalArgumentException("Unknown FSCAN invocation option");
      String flag = parameters.get(Urn.SINGLE_PARAMETER_KEY);
      String mode = parameters.getOrDefault("mode", flag == null ? "best" : flag);
      if ((flag != null && (!"coverage".equals(flag) || !flag.equals(mode))) || !List.of("best", "coverage").contains(mode)) {
        throw new IllegalArgumentException("Expected FSCAN mode best or coverage");
      }
      boolean coverage = "coverage".equals(mode);
      String id = parameters.get("id");
      Integer level = parameters.containsKey("level") ? integer(parameters.get("level"), 10_000) : null;
      if (id != null && (!id.matches("[A-Za-z0-9_-]{1,63}\\.[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}") || level != null || coverage)) {
        throw new IllegalArgumentException("Use FSCAN id=source.featureId by itself as a selection mode");
      }
      double minimum = Double.parseDouble(parameters.getOrDefault("min", "0.05"));
      String policy = parameters.getOrDefault("levelPolicy", "selected");
      boolean finer = policy.equals("finer");
      if (!Double.isFinite(minimum) || minimum < 0 || minimum > 1
          || !List.of("selected", "finer").contains(policy)
          || (!coverage && (parameters.containsKey("min") || parameters.containsKey("levelPolicy")))
          || (finer && level != null)) {
        throw new IllegalArgumentException("Invalid FSCAN coverage threshold or level policy");
      }
      return new Options(id, level, coverage, finer, minimum, integer(parameters.getOrDefault("buffer", "0"), 100),
          bool(parameters.getOrDefault("simplify", "true")), bool(parameters.getOrDefault("intersect", "false")));
    }

    private static int integer(String value, int max) {
      int number = Integer.parseInt(value);
      if (number < 0 || number > max) throw new IllegalArgumentException("FSCAN level or buffer is outside its supported range");
      return number;
    }

    private static boolean bool(String value) {
      if ("true".equalsIgnoreCase(value)) return true;
      if ("false".equalsIgnoreCase(value)) return false;
      throw new IllegalArgumentException("Expected true or false for FSCAN boolean option");
    }
  }
}
