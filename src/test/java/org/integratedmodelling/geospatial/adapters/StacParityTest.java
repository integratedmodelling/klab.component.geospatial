package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.sun.net.httpserver.HttpServer;
import java.awt.image.BufferedImage;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.List;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.gce.geotiff.GeoTiffWriter;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.CRS;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.services.KlabService;
import org.integratedmodelling.klab.components.ComponentRegistry;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer;
import org.integratedmodelling.klab.services.base.BaseService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StacParityTest {
  @Test void registeredStacReducesSelectedItemsAndTransportsClassLabels(@TempDir Path temp) throws Exception {
    ServiceConfiguration.injectInstantiators();
    byte[][] images = {
        tiff(temp.resolve("first.tif"), 2, 5, 255, 255),
        tiff(temp.resolve("second.tif"), 2, 7, 9, 255),
        tiff(temp.resolve("third.tif"), 4, 255, 255, 255)
    };
    var appended = new java.util.concurrent.atomic.AtomicBoolean();
    var rasterReads = new java.util.concurrent.atomic.AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      try (exchange) {
        String path = exchange.getRequestURI().getPath();
        byte[] response;
        if (path.endsWith(".tif")) {
          rasterReads.incrementAndGet();
          response = images[Integer.parseInt(path.substring(1, 2)) - 1];
        } else if (path.equals("/collection.json")) {
          response = """
              {"type":"Collection","id":"fixture",
               "extent":{"temporal":{"interval":[["2025-01-01T00:00:00Z",null]]}},
               "assets":{"overview":{"type":"image/tiff","href":"overview.tif",
                 "roles":["overview"],"bands":[{"name":"numeric"}]}},
               "item_assets":{"numeric":{"type":"image/tiff"},"class":{"type":"image/tiff",
                   "file:values":[{"values":[2,4],"summary":"Forest"}],
                   "raster:bands":[{"classification:classes":[{"value":7,"name":"Water"}]}]}},
               "links":[{"rel":"item","href":"3.json"},{"rel":"item","href":"1.json"},
                        {"rel":"item","href":"2.json"},{"rel":"item","href":"0.json"}]}
              """.getBytes(StandardCharsets.UTF_8);
        } else {
          int number = Integer.parseInt(path.substring(1, 2));
          // A time-excluded Item has no readable raster, so a request for it would fail.
          String href = number == 0 ? "excluded.tif" : number + ".tif";
          response = """
              {"type":"Feature","id":"%s","collection":"fixture","bbox":[10,20,12,22],
               "properties":{"datetime":"2025-01-0%sT00:00:00Z"},
               "assets":{"numeric":{"type":"image/tiff","href":"%s"},"class":{"type":"image/tiff","href":"%s"}}}
              """.formatted(number, number == 0 ? (appended.get() ? 6 : 1) : number + 2, href, href).getBytes(StandardCharsets.UTF_8);
        }
        exchange.sendResponseHeaders(200, response.length);
        exchange.getResponseBody().write(response);
      }
    });
    server.start();
    var host = mock(BaseService.class, RETURNS_DEEP_STUBS);
    when(host.serviceType()).thenReturn(KlabService.Type.RESOURCES);
    when(host.serviceId()).thenReturn("stac-parity-fixture");
    var registry = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
    try {
      registry.loadExtensions("org.integratedmodelling.geospatial.adapters");
      var adapter = registry.getAdapter("stac", null, null);
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/collection.json";
      var grid = Geometry.create("T0(1){ttype=PHYSICAL,tstart=1735776000000,tend=1736208000000}"
          + "S2(2,2){bbox=[10 12 20 22],proj=EPSG:4326}");
      var baseUrn = Urn.of("local:reader:test:temporal");
      var resource = Resource.builder(baseUrn.getUrn()).withAdapterType("stac")
          .withParameter("collection", endpoint).withParameter("asset", "numeric")
          .withParameter("nodata", 255).withParameter("aggregation", "sum").build();
      assertEquals(org.integratedmodelling.klab.api.services.runtime.Notification.Level.Info,
          new StacAdapter().validate(resource).getLevel());
      var scope = mock(ContextScope.class);
      assertTrue(adapter.hasContextualizer());
      assertTrue(adapter.getAdapterInfo().isTemporalAvailability());
      var dated = Resource.builder(baseUrn.getUrn()).withAdapterType("stac")
          .withType(org.integratedmodelling.klab.api.knowledge.Artifact.Type.NUMBER)
          .withGeometry(Geometry.create("T1{ttype=grid,tstart=1735689600000,tunit=day,tscope=1,tpolicy=physical}"))
          .withParameter("collection", endpoint).withParameter("asset", "numeric")
          .withParameter("sampleDuration", "P1D").build();
      var bound = adapter.contextualize(dated, grid, scope);
      var support = org.integratedmodelling.common.knowledge.ResourceTime.evidence(bound);
      assertEquals(3, support.spans().size());
      assertNull(support.at(1735776000000L));
      assertNull(support.at(1736121600000L));
      assertFalse(dated.getMetadata().containsKey(org.integratedmodelling.common.knowledge.ResourceTime.SUPPORT));
      assertFalse(bound.getMetadata().toString().contains(".tif"));
      var logical = Resource.builder(baseUrn.getUrn()).withAdapterType("stac")
          .withType(org.integratedmodelling.klab.api.knowledge.Artifact.Type.NUMBER)
          .withGeometry(Geometry.create("T1{ttype=grid,tstart=1735689600000,tunit=day,tscope=1,tpolicy=logical}"))
          .withParameter("collection", endpoint).withParameter("asset", "numeric").build();
      var future = Geometry.create("T1(2){ttype=GRID,tstart=1736121600000,tend=1736208000000,tscope=1,tunit=day}"
          + "S2(2,2){bbox=[10 12 20 22],proj=EPSG:4326}");
      var carried = adapter.contextualize(logical, future, scope);
      assertEquals(1736035200000L, org.integratedmodelling.common.knowledge.ResourceTime.evidence(carried)
          .at(1736121600000L).source());
      assertTrue(org.integratedmodelling.common.knowledge.ResourceTime.evidence(
          adapter.contextualize(logical, grid, scope)).spans().isEmpty());
      assertEquals(0, rasterReads.get());
      var tooWide = Geometry.create("T1(2){ttype=GRID,tstart=1736121600000,tend=1736208000000,tscope=1,tunit=day}"
          + "S2(3,2){bbox=[10 13 20 22],proj=EPSG:4326}");
      assertTrue(org.integratedmodelling.common.knowledge.ResourceTime.evidence(
          adapter.contextualize(logical, tooWide, scope)).spans().isEmpty());
      appended.set(true);
      var next = org.integratedmodelling.common.knowledge.ResourceTime.evidence(
          adapter.contextualize(dated, future, scope));
      assertEquals(1736121600000L, next.at(1736121600000L).source());
      assertEquals(0, rasterReads.get());
      appended.set(false);
      var observable = PublicAdaptersIT.individual();
      var carriedWire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
      var carriedBuilder = new SerializingDataBuilder("carried", observable, null, grid, null);
      assertTrue(adapter.encode(carried, future, null, carriedBuilder, carriedWire, null, observable,
          baseUrn, Parameters.create(), scope));
      var carriedData = (BaseDataImpl) carriedBuilder.build(carriedWire::finish);
      assertEquals(4d, carriedData.asInstance().getDoubleData().getFirst());
      var restored = mock(ContextScope.class);
      var shard = Geometry.create("T1(2){ttype=GRID,tstart=1736121600000,tend=1736208000000,tscope=1,tunit=day}"
          + "S2(1,2){bbox=[10 11 20 22],proj=EPSG:4326}");
      var token = carried.getMetadata().get(org.integratedmodelling.common.knowledge.ResourceTime.BINDING, String.class);
      var reopened = StacTime.bound(StacCatalog.open(carried, shard, restored), carried,
          StacAssetSelection.from(carried), restored, token);
      assertEquals(List.of("fixture/3"), reopened.stream().map(StacCatalog.Item::key).toList());
      assertThrows(Exception.class, () -> StacTime.bound(StacCatalog.open(carried, shard, restored),
          carried, StacAssetSelection.from(carried), restored, token.replaceFirst("[.][a-f0-9]{64}", "." + "0".repeat(64))));
      for (var entry : Map.of("substitute", new double[]{4, 7, 9, Double.NaN},
          "sum", new double[]{8, 12, 9, Double.NaN}, "avg", new double[]{8.0 / 3, 6, 9, Double.NaN},
          "most_popular_value", new double[]{2, 7, 9, Double.NaN}).entrySet()) {
        Urn urn = Urn.of(baseUrn.getUrn() + "#aggregation=" + entry.getKey());
        var wire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
        var builder = new SerializingDataBuilder("numeric", observable, null, grid, null);
        assertTrue(adapter.encode(resource, grid, null, builder, wire, null, observable, urn,
            Parameters.create(urn.getParameters()), scope), entry.getKey());
        var data = (BaseDataImpl) builder.build(wire::finish);
        assertArrayEquals(entry.getValue(),
            data.asInstance().getDoubleData().stream().mapToDouble(Double::doubleValue).toArray(), 1e-12);
      }
      var imported = new StacAdapter().importCatalog(URI.create(endpoint).toURL(), null).stream()
          .filter(candidate -> candidate.getLocalName().equals("fixture-class")).findFirst().orElseThrow();
      var importedTime = org.integratedmodelling.common.knowledge.ResourceGeometry.timeline(imported.getGeometry());
      assertEquals(1735689600000L, importedTime.start());
      assertNull(importedTime.end());
      var metadata = FeatureWriter.JSON.readTree(imported.getMetadata().get(StacClassification.METADATA, String.class));
      assertEquals("Forest", metadata.path("default").path("2").asText());
      assertEquals("Water", metadata.path("0").path("7").asText());
      resource.getParameters().putAll(Map.of("asset", "class", "aggregation", "most_popular_value"));
      var builder = new SerializingDataBuilder("class", observable, null, grid, null);
      var wire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
      assertTrue(adapter.encode(resource, grid, null, builder, wire, null, observable, baseUrn, Parameters.create(), scope));
      var data = (BaseDataImpl) builder.build(wire::finish);
      var legend = FeatureWriter.JSON.readTree(data.metadata().get(StacClassification.METADATA, String.class));
      assertEquals("Forest", legend.path("2").asText());
      assertEquals("Water", legend.path("7").asText());

      for (var entry : Map.of(2, new double[]{2, Double.NaN, Double.NaN, Double.NaN},
          7, new double[]{Double.NaN, 7, Double.NaN, Double.NaN}).entrySet()) {
        resource.getParameters().put("classValue", entry.getKey());
        var selectedBuilder = new SerializingDataBuilder("selected", observable, null, grid, null);
        var selectedWire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
        assertTrue(adapter.encode(resource, grid, null, selectedBuilder, selectedWire, null, observable,
            baseUrn, Parameters.create(), scope));
        var selectedData = (BaseDataImpl) selectedBuilder.build(selectedWire::finish);
        assertArrayEquals(entry.getValue(),
            selectedData.asInstance().getDoubleData().stream().mapToDouble(Double::doubleValue).toArray());
        var selectedLegend = FeatureWriter.JSON.readTree(
            selectedData.metadata().get(StacClassification.METADATA, String.class));
        assertEquals(1, selectedLegend.size());
        assertTrue(selectedLegend.has(entry.getKey().toString()));
      }

      resource.getParameters().putAll(Map.of("classValue", 2, "aggregation", "substitute"));
      var latestBuilder = new SerializingDataBuilder("latest", observable, null, grid, null);
      var latestWire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
      assertTrue(adapter.encode(resource, grid, null, latestBuilder, latestWire, null, observable,
          baseUrn, Parameters.create(), scope));
      var latestData = (BaseDataImpl) latestBuilder.build(latestWire::finish);
      assertTrue(latestData.asInstance().getDoubleData().stream().allMatch(value -> Double.isNaN(value)));
    } finally {
      server.stop(0);
      registry.closeOwnedBootstrap();
    }
  }

  static byte[] tiff(Path file, int... samples) throws Exception {
    var image = new BufferedImage(2, 2, BufferedImage.TYPE_BYTE_GRAY);
    for (int i = 0; i < samples.length; i++) image.getRaster().setSample(i / 2, 1 - i % 2, 0, samples[i]);
    var coverage = new GridCoverageFactory().create("values", image,
        new ReferencedEnvelope(10, 12, 20, 22, CRS.decode("EPSG:4326", true)));
    var writer = new GeoTiffWriter(file.toFile());
    try { writer.write(coverage, (org.geotools.api.parameter.GeneralParameterValue[]) null); }
    finally { writer.dispose(); }
    return Files.readAllBytes(file);
  }
}
