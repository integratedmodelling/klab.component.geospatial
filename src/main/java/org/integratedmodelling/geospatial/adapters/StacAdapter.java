package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.referencing.CRS;
import org.hortonmachine.gears.io.stac.HMStacAsset;
import org.hortonmachine.gears.io.stac.assets.IHMStacAssetRasterHandler;
import org.hortonmachine.gears.utils.RegionMap;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.scope.*;
import org.integratedmodelling.klab.api.services.resources.adapters.*;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;

@ResourceAdapter(name = "stac", version = Version.CURRENT, embeddable = true, minSizeForSplitting = 1000000L,
    fillCurve = Data.FillCurve.D2_XY, parameters = {
      @Parameter(name = "collection", type = Artifact.Type.URL, description = "STAC collection or catalogue URL"),
      @Parameter(name = "asset", type = Artifact.Type.TEXT, optional = true, description = "Asset ID or band name; omit for item footprints"),
      @Parameter(name = "band", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Zero-based raster band"),
      @Parameter(name = "s3Endpoint", type = Artifact.Type.TEXT, optional = true, description = "HTTP prefix for s3 bucket/key addressing")
    })
public class StacAdapter {
  @ResourceAdapter.Type
  public Artifact.Type getType(Resource resource) {
    var asset = resource.getParameters().get("asset", String.class);
    if (asset == null || asset.isBlank()) return Artifact.Type.OBJECT;
    try { return new StacCatalog(resource.getParameters().get("collection", String.class), null).type(asset); }
    catch (Exception failure) { throw new IllegalArgumentException("Cannot classify STAC asset " + asset, failure); }
  }

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource) {
    try {
      var catalog = new StacCatalog(resource.getParameters().get("collection", String.class), null);
      catalog.type(resource.getParameters().get("asset", String.class));
      return Notification.info("STAC collection available", Notification.Outcome.Success);
    } catch (Exception error) { return Notification.error(error.getMessage()); }
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Urn urn, Data.Builder objects, @KlabFunction.Output Storage.DoubleScanner numbers,
      Geometry geometry, Observable observable, ContextScope scope) throws Exception {
    var catalogue = new StacCatalog(resource.getParameters().get("collection", String.class), geometry);
    String key = resource.getParameters().get("asset", String.class);
    boolean footprints = key == null || key.isBlank();
    var items = catalogue.items();
    if (numbers == null) {
      var writer = new FeatureWriter(objects, observable, geometry, scope, resource.getUrn());
      for (var item : items) {
        if (footprints) writer.write(item.json(), item.json().path("collection").asText());
        else {
          var asset = item.asset(key);
          if (asset == null) continue;
          if (asset.type() != Artifact.Type.OBJECT) throw new IOException("Expected a vector STAC asset: " + key);
          var document = CatalogueHttp.json(resolve(asset.uri(), resource), null);
          for (var feature : FeatureWriter.features(document)) writer.write(feature, item.key() + "/" + key);
        }
      }
      return;
    }
    if (footprints) throw new IllegalArgumentException("Item footprints require an object observation");
    var overrides = Parameters.<String>create(urn.getParameters());
    var options = RasterEncoder.parameters(resource, overrides);
    var mosaic = new RasterEncoder.Mosaic(geometry);
    for (var item : items) {
      var asset = item.asset(key);
      if (asset == null) continue;
      if (asset.type() != Artifact.Type.NUMBER) throw new IOException("Expected a raster STAC asset: " + key);
      var params = Parameters.<String>create(overrides);
      if (asset.band() >= 0 && !options.containsKey("band") && !options.containsKey("bandmixer")) params.put("band", asset.band());
      var bands = asset.data().has("bands") ? asset.data().path("bands") : asset.data().path("raster:bands");
      readRaster(asset, resource, geometry, image -> mosaic.add(image, resource, params, n -> {
        var nodata = bands.path(n).get("nodata");
        return nodata != null && nodata.isNumber() ? new double[]{nodata.asDouble()} : new double[0];
      }));
    }
    mosaic.write(resource, overrides, numbers);
  }

  /** Source-compatible numeric entry point for embedded callers. */
  public void encode(Resource resource, Urn urn, Storage.DoubleScanner numbers, Geometry geometry,
      Observable observable, ContextScope scope) throws Exception {
    encode(resource, urn, null, numbers, geometry, observable, scope);
  }

  private static URI resolve(URI href, Resource resource) {
    if (!"s3".equalsIgnoreCase(href.getScheme())) return href;
    String endpoint = resource.getParameters().get("s3Endpoint", String.class);
    if (endpoint == null) {
      for (String region : List.of("waw4-1","waw3-1"))
        if (href.toString().contains(region)) endpoint = "https://s3." + region + ".cloudferro.com/swift/v1";
    }
    return endpoint == null ? href : URI.create(endpoint.replaceAll("/+$", "") + "/" + href.getAuthority() + href.getRawPath());
  }

  private static void readRaster(StacCatalog.Asset asset, Resource resource, Geometry geometry,
      java.util.function.Consumer<GridCoverage2D> use) throws Exception {
    URI uri = resolve(asset.uri(), resource);
    var data = (ObjectNode) asset.data().deepCopy();
    data.put("href", uri.toString());
    String type = data.path("type").asText("").toLowerCase(Locale.ROOT);
    if (type.contains("cloud-optimized") || type.contains("cog") || "s3".equalsIgnoreCase(uri.getScheme())) {
      var reader = new HMStacAsset(asset.id(), data).getHandler();
      if (!(reader instanceof IHMStacAssetRasterHandler raster)) throw new IOException("No HM raster reader for " + asset.id());
      var properties = asset.item().json().path("properties");
      String crs = data.path("proj:code").asText(properties.path("proj:code").asText(""));
      if (crs.isBlank()) {
        int epsg = data.path("proj:epsg").asInt(properties.path("proj:epsg").asInt(0));
        if (epsg > 0) crs = "EPSG:" + epsg;
      }
      RegionMap window = null;
      if (!crs.isBlank()) {
        var request = Geotools.checkEnvelope(Scale.create(geometry).getSpace().getEnvelope()).transform(CRS.decode(crs, true), true);
        var shape = geometry.dimension(Geometry.Dimension.Type.SPACE).getShape();
        window = RegionMap.fromEnvelopeAndGrid(request, Math.toIntExact(shape.get(0)), Math.toIntExact(shape.get(1)));
      }
      var coverage = raster.readRaster(window);
      try { use.accept(coverage); } finally { RasterEncoder.dispose(coverage); }
    } else {
      var temporary = Files.createTempFile("klab-stac-", ".tif");
      try {
        try (var stream = CatalogueHttp.open(uri, null); var file = Files.newOutputStream(temporary)) {
          stream.transferTo(file);
        }
        RasterEncoder.INSTANCE.withFileCoverage(temporary.toFile(), image -> { use.accept(image); return null; });
      } finally { Files.deleteIfExists(temporary); }
    }
  }

  @ResourceAdapter.BatchIngestor
  public List<Resource> importCatalog(URL url, SessionScope scope) throws Exception {
    var catalog = new StacCatalog(url.toString(), null);
    return catalog.resources();
  }
}
