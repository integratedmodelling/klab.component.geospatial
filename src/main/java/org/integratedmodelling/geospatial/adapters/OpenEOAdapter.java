package org.integratedmodelling.geospatial.adapters;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.digitaltwin.Scheduler;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.resources.adapters.Parameter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;

/** openEO numeric resource, executed by the owning Resources service. */
@ResourceAdapter(name = "openeo", type = Artifact.Type.NUMBER, version = Version.CURRENT, embeddable = false,
    fillCurve = Data.FillCurve.D2_XY, parameters = {
        @Parameter(name = "serviceUrl", type = Artifact.Type.URL, description = "Versioned openEO API root"),
        @Parameter(name = "credentialId", type = Artifact.Type.TEXT, optional = true, description = "Resources vault credential set ID or name"),
        @Parameter(name = "processGraph", type = Artifact.Type.TEXT, optional = true, description = "Inline openEO graph or process JSON"),
        @Parameter(name = "namespace", type = Artifact.Type.URL, optional = true, description = "Legacy URL of an openEO process definition"),
        @Parameter(name = "processId", type = Artifact.Type.TEXT, optional = true, description = "Backend process or definition identifier"),
        @Parameter(name = "processNamespace", type = Artifact.Type.TEXT, optional = true, description = "Namespace for a named backend process"),
        @Parameter(name = "arguments", type = Artifact.Type.TEXT, optional = true, description = "JSON object of graph inputs"),
        @Parameter(name = "format", type = Artifact.Type.TEXT, optional = true, description = "save_result format for a named process"),
        @Parameter(name = "execution", type = Artifact.Type.TEXT, optional = true, enumValues = {"synchronous", "batch"},
            description = "Synchronous result or resumable batch execution"),
        @Parameter(name = "resultAsset", type = Artifact.Type.TEXT, optional = true, description = "GeoTIFF asset key for batch results"),
        @Parameter(name = "batchRunId", type = Artifact.Type.TEXT, optional = true, urnParameter = true,
            description = "Distinguish a new batch run from a retry"),
        @Parameter(name = "budget", type = Artifact.Type.NUMBER, optional = true, description = "Backend-defined cost limit"),
        @Parameter(name = "plan", type = Artifact.Type.TEXT, optional = true, description = "Backend billing plan"),
        @Parameter(name = "space.bbox", type = Artifact.Type.TEXT, optional = true, description = "Argument receiving longitude/latitude bounds"),
        @Parameter(name = "space.shape", type = Artifact.Type.TEXT, optional = true, description = "Argument receiving the WGS84 GeoJSON geometry"),
        @Parameter(name = "space.resolution", type = Artifact.Type.TEXT, optional = true, description = "Argument receiving the grid's X resolution"),
        @Parameter(name = "space.projection", type = Artifact.Type.TEXT, optional = true, description = "Argument receiving the grid's CRS"),
        @Parameter(name = "time.extent", type = Artifact.Type.TEXT, optional = true, description = "Argument receiving the two UTC interval endpoints"),
        @Parameter(name = "time.year", type = Artifact.Type.TEXT, optional = true, description = "Argument receiving the UTC calendar year"),
        @Parameter(name = "timeoutSeconds", type = Artifact.Type.NUMBER, optional = true, description = "Deadline for one invocation"),
        @Parameter(name = "band", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Zero-based raster band"),
        @Parameter(name = "bandmixer", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Raster band reduction"),
        @Parameter(name = "nodata", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Override source NoData"),
        @Parameter(name = "interpolation", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Raster interpolation")
    })
public class OpenEOAdapter {
  private static final long TIFF_LIMIT = 256L * 1024 * 1024;
  private static final String DEFINITION = "openeo.definitionSha256";

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource, Scope scope) {
    try {
      var client = client(resource, scope);
      require(client, batch(resource));
      var process = OpenEOProcess.load(resource, client);
      resource.getMetadata().put(OpenEOProcess.METADATA, process.displayGraph().toString());
      resource.getMetadata().put(DEFINITION, process.digest());
      return Notification.info("openEO process definition available", Notification.Outcome.Success);
    } catch (Exception failure) {
      return Notification.error(failure.getMessage());
    }
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Urn urn, Data.Builder builder, @KlabFunction.Output Storage.DoubleScanner output,
      Geometry geometry, Scheduler.Event event, Scope scope) throws Exception {
    if (output == null) throw new IllegalArgumentException("openEO requires a numeric output grid");
    var client = client(resource, scope);
    boolean batch = batch(resource);
    require(client, batch);
    var process = OpenEOProcess.load(resource, client);
    var display = process.displayGraph();
    String digest = process.digest();
    String pinned = resource.getMetadata().get(DEFINITION, String.class);
    if (pinned != null && !pinned.equals(digest)) throw new IOException("The openEO process definition changed since resource validation");
    var graph = process.bind(resource, urn, geometry, event);
    OpenEOProcess.checkBoundGraph(graph);
    var definition = FeatureWriter.JSON.createObjectNode();
    definition.set("process_graph", OpenEOProcess.canonical(graph));
    if (!batch) client.validate(definition);
    var request = FeatureWriter.JSON.createObjectNode();
    request.set("process", definition);
    String plan = OpenEOProcess.option(resource, "plan");
    if (plan != null) request.put("plan", plan);
    Double budget = resource.getParameters().get("budget", Double.class);
    if (budget != null) {
      if (!Double.isFinite(budget) || budget < 0) throw new IllegalArgumentException("Invalid openEO budget");
      request.put("budget", budget);
    }
    var mosaic = new RasterEncoder.Mosaic(geometry);
    var overrides = Parameters.<String>create(urn.getParameters());
    try (var response = batch ? new OpenEOBatch(client, resource, urn, geometry, request).result(request)
        : client.api("POST", client.backend.resolve("result"), request)) {
      response.expect(200);
      consume(client, response, resource, geometry, overrides, mosaic);
    }
    client.checkActive();
    if (builder != null) {
      builder.metadata(OpenEOProcess.METADATA, display.toString());
      builder.metadata(DEFINITION, digest);
    }
    mosaic.write(resource, overrides, output);
  }

  private static boolean batch(Resource resource) {
    return switch (resource.getParameters().get("execution", "synchronous").strip().toLowerCase(Locale.ROOT)) {
      case "synchronous" -> false;
      case "batch" -> true;
      default -> throw new IllegalArgumentException("Unknown openEO execution mode");
    };
  }

  private static void require(OpenEOClient client, boolean batch) throws IOException {
    if (batch) OpenEOBatch.requireCapabilities(client);
    else client.require("POST", "/result");
  }

  private static OpenEOClient client(Resource resource, Scope scope) throws IOException {
    String url = OpenEOProcess.option(resource, "serviceUrl");
    if (url == null) throw new IllegalArgumentException("Missing openEO serviceUrl");
    int seconds = resource.getParameters().get("timeoutSeconds", batch(resource) ? 600 : 120);
    if (seconds < 1 || seconds > 86_400) throw new IllegalArgumentException("openEO timeoutSeconds must be between 1 and 86400");
    return new OpenEOClient(URI.create(url), scope, OpenEOProcess.option(resource, "credentialId"), Duration.ofSeconds(seconds));
  }

  private static void consume(OpenEOClient client, OpenEOClient.Response response, Resource resource, Geometry geometry,
      Parameters<String> overrides, RasterEncoder.Mosaic mosaic) throws Exception {
    String type = response.header("Content-Type");
    if (type != null && !type.toLowerCase(Locale.ROOT).contains("tiff")
        && !type.toLowerCase(Locale.ROOT).startsWith("application/octet-stream")) {
      throw new IOException("openEO returned a result other than GeoTIFF");
    }
    Path file = Files.createTempFile("klab-openeo-", ".tif");
    try {
      try (var input = response.body(); var output = Files.newOutputStream(file)) {
        byte[] buffer = new byte[64 * 1024];
        long remaining = TIFF_LIMIT;
        int count;
        while ((count = input.read(buffer)) != -1) {
          client.checkActive();
          remaining -= count;
          if (remaining < 0) throw new IOException("openEO GeoTIFF exceeds the download byte budget");
          output.write(buffer, 0, count);
        }
      }
      RasterEncoder.INSTANCE.withFileCoverage(file.toFile(), coverage -> {
        try {
          var target = Geotools.checkEnvelope(Scale.create(geometry).getSpace().getEnvelope())
              .transform(coverage.getCoordinateReferenceSystem2D(), true);
          var bounds = coverage.getEnvelope2D();
          if (!target.intersects(new org.locationtech.jts.geom.Envelope(
              bounds.getMinX(), bounds.getMaxX(), bounds.getMinY(), bounds.getMaxY()))) {
            throw new IllegalArgumentException("openEO GeoTIFF does not intersect the requested extent");
          }
        } catch (org.geotools.api.referencing.operation.TransformException
            | org.geotools.api.referencing.FactoryException failure) {
          throw new IllegalArgumentException("Cannot align openEO result with the requested CRS", failure);
        }
        mosaic.add(coverage, resource, overrides, null);
        return null;
      });
    } finally { Files.deleteIfExists(file); }
  }
}
