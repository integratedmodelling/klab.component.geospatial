package org.integratedmodelling.geospatial.adapters;

import java.io.*;
import org.integratedmodelling.common.knowledge.ResourceTime;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;
import org.geotools.coverage.grid.GridCoverage2D;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.KlabAsset;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.*;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.ResourceSet;
import org.integratedmodelling.klab.api.services.resources.adapters.*;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;
import org.integratedmodelling.klab.api.utils.Utils;

@ResourceAdapter(name = "stac", version = Version.CURRENT, embeddable = true, minSizeForSplitting = 1000000L,
    fillCurve = Data.FillCurve.D2_XY, parameters = {
      @Parameter(name = "collection", type = Artifact.Type.URL, optional = true, description = "STAC collection or catalogue URL"),
      @Parameter(name = "catalogUrl", type = Artifact.Type.URL, optional = true, description = "Catalogue URL when using collectionId"),
      @Parameter(name = "collectionId", type = Artifact.Type.TEXT, optional = true, description = "Collection ID within catalogUrl"),
      @Parameter(name = "asset", type = Artifact.Type.TEXT, optional = true, description = "Asset ID or band name; omit for item footprints"),
      @Parameter(name = "sampleDuration", type = Artifact.Type.TEXT, optional = true,
          description = "Declared validity of instantaneous products, e.g. P1D for daily composites"),
      @Parameter(name = "assetSource", type = Artifact.Type.TEXT, optional = true, description = "Select collection or item assets explicitly"),
      @Parameter(name = "jsonSelector", type = Artifact.Type.TEXT, optional = true, description = "Dotted path into asset metadata"),
      @Parameter(name = "jsonValue", type = Artifact.Type.TEXT, optional = true, description = "Value matched by jsonSelector"),
      @Parameter(name = "cog", type = Artifact.Type.URL, optional = true, description = "Legacy direct COG URL"),
      @Parameter(name = "band", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Zero-based raster band"),
      @Parameter(name = "classValue", type = Artifact.Type.NUMBER, optional = true,
          description = "Keep this raster class code and mark other cells as NoData"),
      @Parameter(name = "bandmixer", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Raster band reduction"),
      @Parameter(name = "nodata", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Override source NoData"),
      @Parameter(name = "aggregation", type = Artifact.Type.TEXT, optional = true, urnParameter = true,
          enumValues = {"substitute", "sum", "avg", "most_popular_value"}, description = "Temporal reduction of valid asset samples"),
      @Parameter(name = "credentialId", type = Artifact.Type.TEXT, optional = true, description = "Catalogue HTTP credential set ID or name"),
      @Parameter(name = "s3CredentialId", type = Artifact.Type.TEXT, optional = true, description = "S3 credential set ID or name"),
      @Parameter(name = "s3Region", type = Artifact.Type.TEXT, optional = true, description = "S3 signing region"),
      @Parameter(name = "s3Endpoint", type = Artifact.Type.TEXT, optional = true, description = "HTTP prefix for s3 bucket/key addressing"),
      @Parameter(name = "s3EndpointUrl", type = Artifact.Type.URL, optional = true, description = "Legacy S3 endpoint URL")
    })
public class StacAdapter {
  @ResourceAdapter.Type
  public Artifact.Type getType(Resource resource, Scope scope) {
    var selection = StacAssetSelection.from(resource);
    if (directCog(resource, selection) != null) return Artifact.Type.NUMBER;
    if (selection.footprints()) return Artifact.Type.OBJECT;
    try { return StacCatalog.open(resource, null, scope).type(selection); }
    catch (Exception failure) { throw new IllegalArgumentException("Cannot classify STAC asset", failure); }
  }

  public Artifact.Type getType(Resource resource) {
    return getType(resource, null);
  }

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource, Scope scope) {
    try {
      var selection = StacAssetSelection.from(resource);
      Long classValue = classValue(resource);
      URI cog = directCog(resource, selection);
      if (classValue != null && cog != null) {
        throw new IllegalArgumentException("classValue requires a STAC raster asset");
      }
      if (cog != null) CogAdapter.validate(cog, resource, scope);
      else {
        var method = aggregation(resource, null);
        var type = StacCatalog.open(resource, null, scope).type(selection);
        if (classValue != null) {
          if (type != Artifact.Type.NUMBER) throw new IllegalArgumentException("classValue requires a STAC raster asset");
          classifiedRasterOptions(RasterEncoder.parameters(resource, Parameters.create()), method);
        }
      }
      return Notification.info("STAC collection available", Notification.Outcome.Success);
    } catch (Exception error) { return Notification.error(error.getMessage()); }
  }

  public Notification validate(Resource resource) {
    return validate(resource, null);
  }

  private static URI directCog(Resource resource, StacAssetSelection selection) {
    if (StacAssetSelection.nonblank(resource.getParameters().get("cog", String.class)) == null) return null;
    if (!selection.footprints()
        || StacAssetSelection.nonblank(resource.getParameters().get("catalogUrl", String.class)) != null
        || StacAssetSelection.nonblank(resource.getParameters().get("collectionId", String.class)) != null) {
      throw new IllegalArgumentException("Direct COG cannot be combined with STAC asset selection or catalogUrl/collectionId");
    }
    // Legacy configurations could retain collection metadata alongside an explicit COG URL.
    return CogAdapter.source(resource, "cog");
  }

  @ResourceAdapter.Contextualizer(availability = true)
  public Resource contextualize(Resource resource, Geometry geometry, Scope scope) throws Exception {
    var selection = StacAssetSelection.from(resource);
    if (selection.footprints() || "collection".equals(selection.source())
        || directCog(resource, selection) != null || resource.getGeometry() == null
        || resource.getGeometry().dimension(Geometry.Dimension.Type.TIME) == null
        || geometry == null || geometry.dimension(Geometry.Dimension.Type.TIME) == null) return resource;
    return StacTime.select(resource, geometry, scope, selection);
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Urn urn, Data.Builder objects, @KlabFunction.Output Storage.DoubleScanner numbers,
      Geometry geometry, Observable observable, ContextScope scope) throws Exception {
    var selection = StacAssetSelection.from(resource);
    Long classValue = classValue(resource);
    URI cog = directCog(resource, selection);
    if (classValue != null && (cog != null || selection.footprints() || numbers == null)) {
      throw new IllegalArgumentException("classValue requires a STAC raster asset and numeric output");
    }
    if (cog != null) {
      CogAdapter.encode(cog, resource, urn, numbers, geometry, scope);
      return;
    }
    var catalogue = StacCatalog.open(resource, geometry, scope);
    var collectionAsset = catalogue.collectionAsset(selection);
    if (collectionAsset == null && "collection".equals(selection.source())) {
      throw new IOException("STAC collection asset was not found");
    }
    var token = resource.getMetadata().get(ResourceTime.BINDING, String.class);
    var items = collectionAsset != null ? List.<StacCatalog.Item>of()
        : token == null ? catalogue.items() : StacTime.bound(catalogue, resource, selection, scope, token);
    if (numbers == null) {
      var writer = new FeatureWriter(objects, observable, geometry, scope, resource.getUrn());
      if (collectionAsset != null) writeFeatures(writer, collectionAsset, "collection", catalogue.access);
      for (var item : items) {
        if (selection.footprints()) writer.write(item.json(), item.json().path("collection").asText());
        else {
          var asset = item.asset(selection);
          if (asset == null) continue;
          writeFeatures(writer, asset, item.key(), catalogue.access);
        }
      }
      return;
    }
    if (selection.footprints()) throw new IllegalArgumentException("Item footprints require an object observation");
    var overrides = Parameters.<String>create(urn.getParameters());
    var options = RasterEncoder.parameters(resource, overrides);
    var method = aggregation(resource, urn);
    var assets = new ArrayList<StacCatalog.Asset>();
    if (collectionAsset != null) assets.add(collectionAsset);
    for (var item : items) {
      var asset = item.asset(selection);
      if (asset != null) assets.add(asset);
    }

    var labels = new TreeMap<String, String>();
    for (var asset : assets) {
      if (asset.type() != Artifact.Type.NUMBER) throw new IOException("Expected a raster STAC asset: " + asset.id());
      int band = selectedBand(asset, options);
      StacClassification.merge(labels, catalogue.classification(asset, collectionAsset == null).band(band));
    }
    if (classValue != null || !labels.isEmpty()) {
      classifiedRasterOptions(options, method);
      overrides.put("interpolation", "nearest");
    }
    if (classValue != null) labels.keySet().retainAll(Set.of(classValue.toString()));
    var mosaic = new RasterEncoder.Mosaic(geometry, method);
    for (var asset : assets) addRaster(mosaic, asset, resource, geometry, overrides, options, catalogue.access);
    if (objects != null && !labels.isEmpty()) {
      objects.metadata(StacClassification.METADATA, FeatureWriter.JSON.valueToTree(labels).toString());
    }
    if (classValue == null) mosaic.write(resource, overrides, numbers);
    else mosaic.write(resource, overrides, numbers, value -> value == classValue ? value : Double.NaN);
  }

  private static Long classValue(Resource resource) {
    var value = resource.getParameters().get("classValue", Double.class);
    if (value == null) return null;
    if (!Double.isFinite(value) || value != Math.rint(value) || Math.abs(value) > 9007199254740991L) {
      throw new IllegalArgumentException("classValue must be an exactly representable integer");
    }
    return value.longValue();
  }

  private static void classifiedRasterOptions(Parameters<String> options, RasterEncoder.Mosaic.Aggregation method) {
    if (method == RasterEncoder.Mosaic.Aggregation.AVG || method == RasterEncoder.Mosaic.Aggregation.SUM
        || options.containsKey("bandmixer")) {
      throw new IllegalArgumentException("Classified STAC rasters require substitute or mode without band mixing");
    }
    if (StacAssetSelection.nonblank(options.get("transform", String.class)) != null) {
      throw new IllegalArgumentException("Classified STAC rasters cannot transform source codes");
    }
    String interpolation = options.get("interpolation", String.class);
    if (interpolation != null && !Set.of("nearest", "nearest-neighbor", "nearest_neighbor")
        .contains(interpolation.trim().toLowerCase(Locale.ROOT))) {
      throw new IllegalArgumentException("Classified STAC rasters require nearest-neighbor interpolation");
    }
  }

  private static RasterEncoder.Mosaic.Aggregation aggregation(Resource resource, Urn urn) {
    String value = urn == null ? null : urn.getParameters().get("aggregation");
    if (value == null) value = resource.getParameters().get("aggregation", "substitute");
    return switch (value.strip().toLowerCase(Locale.ROOT)) {
      case "substitute" -> RasterEncoder.Mosaic.Aggregation.SUBSTITUTE;
      case "sum" -> RasterEncoder.Mosaic.Aggregation.SUM;
      case "avg", "mean" -> RasterEncoder.Mosaic.Aggregation.AVG;
      case "most_popular_value", "mode" -> RasterEncoder.Mosaic.Aggregation.MOST_POPULAR_VALUE;
      default -> throw new IllegalArgumentException("Unknown STAC aggregation: " + value);
    };
  }

  private static int selectedBand(StacCatalog.Asset asset, Parameters<String> options) {
    return options.get("band", Math.max(0, asset.band()));
  }

  private static void writeFeatures(FeatureWriter writer, StacCatalog.Asset asset, String source, StacAccess access)
      throws Exception {
    if (asset.type() != Artifact.Type.OBJECT) throw new IOException("Expected a vector STAC asset: " + asset.id());
    var document = CatalogueHttp.jsonStac(asset.uri(), null, access);
    for (var feature : FeatureWriter.features(document)) writer.write(feature, source + "/" + asset.id());
  }

  private static void addRaster(RasterEncoder.Mosaic mosaic, StacCatalog.Asset asset, Resource resource,
      Geometry geometry, Parameters<String> overrides, Parameters<String> options, StacAccess access) throws Exception {
    var params = Parameters.<String>create(overrides);
    if (asset.band() >= 0 && !options.containsKey("band") && !options.containsKey("bandmixer")) params.put("band", asset.band());
    var bands = asset.data().has("bands") ? asset.data().path("bands") : asset.data().path("raster:bands");
    readRaster(asset, geometry, access, image -> mosaic.add(image, resource, params, n -> {
      var nodata = bands.path(n).get("nodata");
      return nodata != null && nodata.isNumber() ? new double[]{nodata.asDouble()} : new double[0];
    }));
  }

  /** Source-compatible numeric entry point for embedded callers. */
  public void encode(Resource resource, Urn urn, Storage.DoubleScanner numbers, Geometry geometry,
      Observable observable, ContextScope scope) throws Exception {
    encode(resource, urn, null, numbers, geometry, observable, scope);
  }

  private static void readRaster(StacCatalog.Asset asset, Geometry geometry, StacAccess access,
      java.util.function.Consumer<GridCoverage2D> use) throws Exception {
    URI uri = asset.uri();
    String type = asset.data().path("type").asText("").toLowerCase(Locale.ROOT);
    if (type.contains("cloud-optimized") || type.contains("cog") || "s3".equalsIgnoreCase(uri.getScheme())) {
      CogReader.read(uri, geometry, access, use);
    } else {
      var temporary = Files.createTempFile("klab-stac-", ".tif");
      try {
        try (var stream = CatalogueHttp.openStac(uri, null, access); var file = Files.newOutputStream(temporary)) {
          long remaining = 256L * 1024 * 1024;
          var buffer = new byte[64 * 1024];
          for (int count; (count = stream.read(buffer)) != -1; ) {
            remaining -= count;
            if (remaining < 0) throw new IOException("STAC GeoTIFF exceeds the download byte budget");
            file.write(buffer, 0, count);
          }
        }
        RasterEncoder.INSTANCE.withFileCoverage(temporary.toFile(), image -> { use.accept(image); return null; });
      } finally { Files.deleteIfExists(temporary); }
    }
  }

  @ResourceAdapter.BatchIngestor
  public List<Resource> importCatalog(URL url, SessionScope scope) throws Exception {
    String source = url.toExternalForm();
    var options = new HashMap<String, String>();
    if (url.getRef() != null) {
      source = source.substring(0, source.indexOf('#'));
      for (String field : url.getRef().split("&")) {
        String[] parts = field.split("=", 2);
        if (parts.length != 2 || !Set.of("regex", "collectionId").contains(parts[0])
            || options.putIfAbsent(parts[0], URLDecoder.decode(parts[1], StandardCharsets.UTF_8)) != null) {
          throw new IllegalArgumentException("Invalid STAC import fragment; use collectionId and/or regex");
        }
      }
    }
    String regex = StacAssetSelection.nonblank(options.get("regex"));
    var catalog = new StacCatalog(source, null, scope);
    return catalog.resources(StacAssetSelection.nonblank(options.get("collectionId")),
        regex == null ? null : Pattern.compile(regex));
  }

  @Importer(schema = "catalog", knowledgeClass = KlabAsset.KnowledgeClass.RESOURCE,
      description = "Import STAC footprints and supported assets into a project",
      properties = {
          @KlabFunction.Argument(name = "url", type = Artifact.Type.TEXT, description = "STAC catalogue or collection URL"),
          @KlabFunction.Argument(name = "project", type = Artifact.Type.TEXT, description = "Destination project name"),
          @KlabFunction.Argument(name = "collectionId", type = Artifact.Type.TEXT, optional = true, description = "Limit import to one collection"),
          @KlabFunction.Argument(name = "regex", type = Artifact.Type.TEXT, optional = true, description = "Full-match regular expression for asset keys"),
          @KlabFunction.Argument(name = "credentialId", type = Artifact.Type.TEXT, optional = true, description = "Catalogue credential set ID or name"),
          @KlabFunction.Argument(name = "s3CredentialId", type = Artifact.Type.TEXT, optional = true, description = "S3 credential set ID or name"),
          @KlabFunction.Argument(name = "s3Endpoint", type = Artifact.Type.TEXT, optional = true, description = "S3-compatible endpoint"),
          @KlabFunction.Argument(name = "s3Region", type = Artifact.Type.TEXT, optional = true, description = "S3 signing region")
      })
  public static ResourceSet importCatalog(Parameters<String> input, ResourcesService service, UserScope scope)
      throws Exception {
    String project = input.get("project", String.class);
    String owner = scope.getUser().getUsername();
    if (project == null || !project.matches("[A-Za-z0-9._-]+") || !owner.matches("[A-Za-z0-9._@-]+")) {
      throw new IllegalArgumentException("Expected a project name and a valid local resource owner");
    }
    String url = StacAssetSelection.nonblank(input.get("url", String.class));
    if (url == null) throw new IllegalArgumentException("Missing STAC catalogue URL");
    String filter = StacAssetSelection.nonblank(input.get("regex", String.class));
    var catalogue = new StacCatalog(url, null, scope, input);
    var resources = catalogue.resources(StacAssetSelection.nonblank(input.get("collectionId", String.class)),
        filter == null ? null : Pattern.compile(filter), "local:" + owner + ":" + project);
    var results = new ArrayList<ResourceSet>();
    for (var resource : resources) results.addAll(service.submit(resource, ResourcesService.SubmissionMode.ADD, scope));
    return Utils.Resources.merge(results.toArray(ResourceSet[]::new));
  }
}
