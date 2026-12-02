package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.awt.image.BandedSampleModel;
import java.awt.image.DataBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.eclipse.imagen.TiledImage;
import org.eclipse.imagen.media.range.NoDataContainer;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.gce.geotiff.GeoTiffWriter;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.CRS;
import org.integratedmodelling.common.services.ServiceStartupOptions;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.scope.UserScope;
import org.integratedmodelling.klab.api.services.KlabService;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.ResourceSet;
import org.integratedmodelling.klab.api.services.resources.impl.ResourceImpl;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.services.base.BaseService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RasterConversionTest {
  private static final double NA = Double.NaN;
  private static final String URN = "local:test:rasters:elevation";
  private final Geometry grid = grid(10, 13);
  private final ResourceImpl resource = new ResourceImpl();

  @BeforeAll static void configure() { ServiceConfiguration.injectInstantiators(); }

  private static Geometry grid(int west, int east) {
    return Geometry.create("S2(3,2){bbox=[" + west + " " + east + " 20 22],proj=EPSG:4326}");
  }

  private static GridCoverage2D coverage(int left, int top) throws Exception {
    var model = new BandedSampleModel(DataBuffer.TYPE_DOUBLE, 3, 2, 2);
    var colors = new java.awt.image.ComponentColorModel(
        java.awt.color.ColorSpace.getInstance(java.awt.color.ColorSpace.CS_GRAY), true, false,
        java.awt.Transparency.TRANSLUCENT, DataBuffer.TYPE_DOUBLE);
    var image = new TiledImage(left, top, 3, 2, left, top, model, colors);
    double[][] north = {{-4, -2}, {-9999, -3}, {NA, -111}};
    double[][] south = {{2, 8}, {3, 3}, {0, -5}};
    for (int x = 0; x < 3; x++) {
      for (int band = 0; band < 2; band++) {
        image.setSample(left + x, top, band, north[x][band]);
        image.setSample(left + x, top + 1, band, south[x][band]);
      }
    }
    var extent = new ReferencedEnvelope(10, 13, 20, 22, CRS.decode("EPSG:4326", true));
    return new GridCoverageFactory().create("elevation", image, extent, null, null,
        Map.of(NoDataContainer.GC_NODATA, new NoDataContainer(new double[]{-9999, -111})));
  }

  /** X increases eastwards, Y increases northwards. Visits can be sparse or out of raster order. */
  private static final class Cells implements Storage.DoubleScanner {
    final int[] offsets;
    final double[] values = new double[6];
    final Storage.Shard shard;
    int index;
    Cells(Geometry geometry, int... offsets) {
      this.offsets = offsets.length == 0 ? IntStream.range(0, 6).toArray() : offsets;
      Arrays.fill(values, NA);
      shard = mock(Storage.Shard.class);
      when(shard.getGeometry()).thenReturn(geometry);
      when(shard.getShardingStrategy()).thenReturn(new org.integratedmodelling.klab.api.data.Data.ShardingStrategy(
          org.integratedmodelling.klab.api.data.Data.FillCurve.D2_XY, 1, 0, 0, Storage.Type.DOUBLE));
    }
    @Override public Storage.Shard shard() { return shard; }
    @Override public long size() { return 6; }
    @Override public long position() { return hasNext() ? offsets[index] : size(); }
    @Override public boolean hasNext() { return index < offsets.length; }
    @Override public long nextLong() { return offsets[index++]; }
    @Override public void spatialCoordinates(long[] xy) { xy[0] = offsets[index] / 2; xy[1] = offsets[index] % 2; }
    @Override public boolean isValid() { return !Double.isNaN(peek()); }
    @Override public double peek() { return values[offsets[index]]; }
    @Override public double get() { return values[offsets[index++]]; }
    @Override public void add(double value) { values[offsets[index++]] = value; }
  }

  private double[] encode(GridCoverage2D coverage, Geometry geometry, Parameters<String> parameters) {
    var cells = new Cells(geometry);
    RasterEncoder.INSTANCE.encodeFromCoverage(resource, parameters, coverage, geometry, cells, null);
    assertEquals(6, cells.index);
    return cells.values;
  }

  @Test void worldCoordinatesAccountForOriginOrientationAndAShiftOfEqualArea() throws Exception {
    var coverage = coverage(7, -3);
    assertEquals(7, coverage.getRenderedImage().getMinX());
    assertEquals(-3, coverage.getRenderedImage().getMinY());
    assertArrayEquals(new double[]{2, -4, 3, NA, 0, NA}, encode(coverage, grid, Parameters.create()));
    assertArrayEquals(new double[]{3, NA, 0, NA, NA, NA},
        encode(coverage, grid(11, 14), Parameters.create()));
    var sparse = new Cells(grid, 4, 1, 2);
    RasterEncoder.INSTANCE.encodeFromCoverage(resource, Parameters.create(), coverage, grid, sparse, null);
    assertArrayEquals(new double[]{NA, -4, 3, NA, 0, NA}, sparse.values);
  }

  @Test void bilinearInterpolationCannotTurnAMissingNeighbourIntoAnElevation() throws Exception {
    var shifted = Geometry.create("S2(3,2){bbox=[10.5 13.5 20 22],proj=EPSG:4326}");
    var result = encode(coverage(0, 0), shifted, Parameters.create("interpolation", "bilinear"));
    assertArrayEquals(new double[]{2.5, NA, 1.5, NA, NA, NA}, result);
  }

  @Test void everyMixerUsesOnlyValidBandsAndReturnsMissingForAnEmptyCell() throws Exception {
    var coverage = coverage(7, -3);
    var expected = Map.of(
        "max_value", new double[]{8, -2, 3, -3, 0, NA},
        "MIN_VALUE", new double[]{2, -4, 3, -3, -5, NA},
        "avg_value", new double[]{5, -3, 3, -3, -2.5, NA},
        "sum_value", new double[]{10, -6, 6, -3, -5, NA},
        "band_max_value", new double[]{1, 1, 0, 1, 0, NA},
        "band_min_value", new double[]{0, 0, 0, 1, 1, NA});
    for (var entry : expected.entrySet()) {
      assertArrayEquals(entry.getValue(),
          encode(coverage, grid, Parameters.create("bandMixer", entry.getKey())), entry.getKey());
    }
  }

  @Test void resourceBandUrnAliasesAndTransformHaveDefinedPrecedence() throws Exception {
    var coverage = coverage(0, 0);
    resource.getParameters().put("band", 1);
    assertArrayEquals(new double[]{8, -2, 3, -3, -5, NA}, encode(coverage, grid, Parameters.create()));
    resource.getParameters().put("noData", 0);
    assertArrayEquals(new double[]{4, NA, 6, -19998, 0, NA},
        encode(coverage, grid, Parameters.create("band", "0", "nodata", "-4", "transform", "self * 2")));
    var cells = new Cells(grid);
    for (var options : List.of(Parameters.<String>create("band", "2"), Parameters.<String>create("bandmixer", "unknown"))) {
      assertThrows(IllegalArgumentException.class,
          () -> RasterEncoder.INSTANCE.encodeFromCoverage(resource, options, coverage, grid, cells, null));
      assertEquals(0, cells.index);
    }
  }

  @Test void exportAndImportUseIndependentNorthUpControlPointsAndDoublePrecision(@TempDir Path temp) throws Exception {
    var cells = new Cells(grid, 5, 0, 1);
    cells.values[0] = 123.00000000001;
    cells.values[1] = -4;
    cells.values[5] = 1e40;
    var state = mock(Observation.class);
    var observable = mock(Observable.class);
    when(state.getObservable()).thenReturn(observable);
    when(observable.getName()).thenReturn("elevation");
    var coverage = Geotools.stateToCoverage(state, cells, null, false);
    var image = coverage.getRenderedImage().getData();
    assertEquals(-4, image.getSampleDouble(0, 0, 0)); // northwest
    assertEquals(cells.values[0], image.getSampleDouble(0, 1, 0)); // southwest
    assertEquals(1e40, image.getSampleDouble(2, 0, 0)); // northeast
    var roundTrip = new Cells(grid);
    Geotools.coverageToState(coverage, state, roundTrip);
    assertArrayEquals(cells.values, roundTrip.values);
    coverage.dispose(true);
    cells.index = 0;
    var file = temp.resolve("reopened.tif");
    try (var stream = new org.integratedmodelling.geospatial.library.GeodataIO().exportGeotiffContinuous(state, cells, null)) {
      java.nio.file.Files.copy(stream, file);
    }
    var sidecar = temp.resolve("reopened.tif.aux.xml");
    java.nio.file.Files.writeString(sidecar, "<PAMDataset/>");
    var options = mock(ServiceStartupOptions.class);
    when(options.getDataDir()).thenReturn(temp.resolve("host").toFile());
    when(options.getServiceType()).thenReturn(KlabService.Type.RESOURCES);
    var host = mock(BaseService.class, withSettings().extraInterfaces(ResourcesService.class));
    when(host.startupOptions()).thenReturn(options);
    var service = (ResourcesService) host;
    var scope = mock(UserScope.class);
    var captured = org.mockito.ArgumentCaptor.forClass(Resource.class);
    when(service.importResource(captured.capture(), same(scope)))
        .thenReturn(java.util.concurrent.CompletableFuture.completedFuture(new ResourceSet()));
    RasterAdapter.importGeotiff(file.toFile(), service, scope);
    var imported = captured.getValue();
    RasterAdapter.importGeotiff(file.toFile(), service, scope);
    assertEquals(imported.getLocalFiles(), captured.getValue().getLocalFiles());
    Files.delete(file);
    Files.delete(sidecar);
    assertEquals(1, imported.getMetadata().get("bandCount"));
    assertEquals(List.of("data.tif", "data.tif.aux.xml"),
        imported.getLocalFiles().stream().map(java.io.File::getName).toList());
    assertEquals("<PAMDataset/>", Files.readString(imported.getLocalFiles().get(1).toPath()));
    assertEquals(grid.dimension(Geometry.Dimension.Type.SPACE).getShape(),
        imported.getGeometry().dimension(Geometry.Dimension.Type.SPACE).getShape());
    var reopened = new Cells(grid);
    new RasterAdapter().encode(imported, Urn.of(URN), reopened, grid, null, null);
    assertArrayEquals(cells.values, reopened.values);

    var geojson = temp.resolve("sites.geojson");
    Files.writeString(geojson, FeatureIngestionTest.collection(FeatureIngestionTest.point("station", 10)));
    GeoJsonAdapter.importFile(geojson.toFile(), service, scope);
    var sites = captured.getValue();
    Files.delete(geojson);
    assertEquals("sites.geojson", sites.getLocalName());
    assertEquals("station", FeatureWriter.JSON.readTree(sites.getLocalFiles().getFirst())
        .path("features").get(0).path("id").asText());
  }

  @Test void categoricalTiffContainsDictionaryCodesLabelsAndMissingCells(@TempDir Path temp) throws Exception {
    var cells = new Cells(grid);
    var keyed = mock(Storage.KeyScanner.class);
    when(keyed.shard()).thenReturn(cells.shard());
    when(keyed.view()).thenThrow(new UnsupportedOperationException());
    when(keyed.hasNext()).thenAnswer(call -> cells.hasNext());
    when(keyed.isValid()).thenAnswer(call -> cells.index != 1);
    doAnswer(call -> { cells.spatialCoordinates(call.getArgument(0)); return null; }).when(keyed).spatialCoordinates(any());
    when(keyed.get()).thenAnswer(call -> cells.index++ % 2 == 0 ? "land" : "water");
    var dictionary = mock(org.integratedmodelling.klab.api.data.mediation.classification.DataKey.class);
    when(keyed.key()).thenReturn(dictionary);
    when(dictionary.reverseLookup("land")).thenReturn(7);
    when(dictionary.reverseLookup("water")).thenReturn(23);
    when(dictionary.getAllValues()).thenReturn(List.of(
        org.integratedmodelling.klab.api.collections.Pair.of(7, "Land"),
        org.integratedmodelling.klab.api.collections.Pair.of(23, "Water")));
    var observation = mock(Observation.class, RETURNS_DEEP_STUBS);
    when(observation.getObservable().getName()).thenReturn("land cover");
    var file = temp.resolve("classes.tif");
    try (var stream = new org.integratedmodelling.geospatial.library.GeodataIO().exportGeotiffCategorical(
        observation, keyed, dictionary, null)) { java.nio.file.Files.copy(stream, file); }
    RasterEncoder.INSTANCE.withFileCoverage(file.toFile(), image -> {
      var reopened = new Cells(grid);
      Geotools.coverageToState(image, observation, reopened);
      assertArrayEquals(new double[]{7, NA, 7, 23, 7, 23}, reopened.values);
      return null;
    });
    try (var input = javax.imageio.ImageIO.createImageInputStream(file.toFile())) {
      var reader = javax.imageio.ImageIO.getImageReaders(input).next();
      try {
        reader.setInput(input);
        var xml = reader.getImageMetadata(0);
        var tree = xml.getAsTree(xml.getNativeMetadataFormatName());
        var attrs = ((org.w3c.dom.Element) tree).getElementsByTagName("TIFFAscii");
        boolean found = false;
        for (int i=0; i<attrs.getLength(); i++) {
          String value = ((org.w3c.dom.Element) attrs.item(i)).getAttribute("value");
          found |= value.contains("Land") && value.contains("Water");
        }
        assertTrue(found, "Embedded TIFF category labels");
      } finally { reader.dispose(); }
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"1.0.0", "1.1.1", "2.0.1"})
  void negotiatedWcsReadsRealCoverageWithNativeAxisLabels(String version, @TempDir Path temp) throws Exception {
    var file = temp.resolve("north.tif").toFile();
    var tiff = new GeoTiffWriter(file);
    try { tiff.write(coverage(0,0),null); } finally { tiff.dispose(); }
    var received = new java.util.concurrent.atomic.AtomicReference<String>();
    var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/wcs", exchange -> {
      try (exchange) {
        String q = exchange.getRequestURI().getQuery();
        byte[] response;
        if (q.toLowerCase(java.util.Locale.ROOT).contains("getcapabilities")) {
          String entry = version.equals("1.0.0") ? "<CoverageOfferingBrief><name>north</name><lonLatEnvelope><pos>10 20</pos><pos>13 22</pos></lonLatEnvelope></CoverageOfferingBrief>"
              : "<CoverageSummary><" + (version.startsWith("2") ? "CoverageId" : "Identifier") + ">north</"
              + (version.startsWith("2") ? "CoverageId" : "Identifier") + "><WGS84BoundingBox><LowerCorner>10 20</LowerCorner><UpperCorner>13 22</UpperCorner></WGS84BoundingBox></CoverageSummary>";
          response = ("<Capabilities version='" + version + "'>" + entry + "</Capabilities>").getBytes();
        } else if (q.contains("DescribeCoverage")) {
          response = ("<CoverageDescriptions><CoverageDescription><Envelope axisLabels='Lat Long' srsName='EPSG:4326'>"
              + "<lowerCorner>20 10</lowerCorner><upperCorner>22 13</upperCorner></Envelope>"
              + "<GridEnvelope><low>4 8</low><high>6 9</high></GridEnvelope>"
              + "<rangeType><field name='first'><nilValue>-9999</nilValue></field>"
              + "<field name='second'><nilValue>-111</nilValue></field></rangeType></CoverageDescription></CoverageDescriptions>").getBytes();
        } else { received.set(q); response=java.nio.file.Files.readAllBytes(file.toPath()); }
        exchange.sendResponseHeaders(200,response.length); exchange.getResponseBody().write(response);
      }
    });
    server.start();
    try {
      String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/wcs";
      resource.getParameters().putAll(Map.of("wcsVersion",version,"serviceUrl",url,"wcsIdentifier","north"));
      var cells = new Cells(grid);
      new WCSAdapter().encode(resource, Urn.of(URN+"#band=1"), cells, grid, null, null);
      assertArrayEquals(new double[]{8, -2, 3, -3, -5, NA}, cells.values);
      assertTrue(received.get().contains("version="+version));
      if (version.startsWith("2")) {
        assertTrue(received.get().contains("subset=Long(10.0,13.0)"),received.get());
        assertTrue(received.get().contains("subset=Lat(20.0,22.0)"),received.get());
      }
      var service = WCSAdapter.getService(url,org.integratedmodelling.klab.api.data.Version.create(version));
      assertEquals(List.of(3L,2L),service.getLayer("north").getGeometry().dimension(Geometry.Dimension.Type.SPACE).getShape());
    } finally { server.stop(0); }
  }

  @Test void fileWcsAndStacUseTheSameGeoreferencedBand(@TempDir Path temp) throws Exception {
    var source = coverage(0, 0);
    var file = temp.resolve("elevation.tif").toFile();
    var writer = new GeoTiffWriter(file);
    try { writer.write(source, null); } finally { writer.dispose(); }
    resource.setLocalFiles(List.of(file));
    var urn = Urn.of(URN + "#band=1&noData=-111");
    var expected = new double[]{8, -2, 3, -3, -5, NA};
    var local = new Cells(grid);
    new RasterAdapter().encode(resource, urn, local, grid, null, null);
    assertArrayEquals(expected, local.values);
    var wire = org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer.create(grid,
        org.integratedmodelling.klab.api.data.Data.FillCurve.D2_YX, Storage.DoubleScanner.class);
    new RasterAdapter().encode(resource, urn, (Storage.DoubleScanner) wire, grid, null, null);
    var quality = mock(Observable.class); when(quality.getUrn()).thenReturn("geography:Elevation");
    var encoded = new org.integratedmodelling.common.data.SerializingDataBuilder("elevation", quality, null, grid, null)
        .build(wire::finish);
    var payload = new java.io.ByteArrayOutputStream();
    ((org.integratedmodelling.common.data.BaseDataImpl) encoded).copyTo(payload);
    var avro = new org.apache.avro.specific.SpecificDatumReader<>(org.integratedmodelling.klab.common.data.Instance.class);
    var decoded = avro.read(null, org.apache.avro.io.DecoderFactory.get().binaryDecoder(payload.toByteArray(), null));
    var receiver = new Cells(grid, 4, 1, 5, 0, 3, 2);
    org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer.copyTo(
        org.integratedmodelling.common.data.BaseDataImpl.create(decoded,List.of()), receiver);
    assertArrayEquals(expected, receiver.values);
    // WCS caches the response bytes; use a real multiband GeoTIFF as its response.
    try (var input = java.nio.file.Files.newInputStream(file.toPath())) {
      var cached = WCSAdapter.getAdjustedCoverage(input, grid);
      try {
        var downloaded = new Cells(grid);
        RasterEncoder.INSTANCE.encodeFile(resource, Parameters.create(urn.getParameters()), cached, grid, downloaded, null);
        assertArrayEquals(expected, downloaded.values);
      } finally { java.nio.file.Files.delete(cached.toPath()); }
    }
    var stac = new Cells(grid);
    var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
    var paths = Map.of("/collection", """
        {"type":"Collection","id":"fixture","links":[{"rel":"item","href":"item"}]}""",
        "/item", """
        {"type":"Feature","id":"one","collection":"fixture","bbox":[10,20,13,22],"geometry":null,
         "properties":{"datetime":"2024-01-01T00:00:00Z"},"assets":{"elevation":{"type":"image/tiff","href":"elevation.tif",
         "raster:bands":[{"nodata":-9999},{"nodata":-111}]}}}""");
    server.createContext("/", exchange -> {
      try (exchange) {
        String path = exchange.getRequestURI().getPath();
        byte[] bytes = path.endsWith(".tif") ? java.nio.file.Files.readAllBytes(file.toPath())
            : paths.get(path).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, bytes.length); exchange.getResponseBody().write(bytes);
      }
    });
    server.start();
    try {
      resource.getParameters().put("collection", "http://127.0.0.1:" + server.getAddress().getPort() + "/collection");
      resource.getParameters().put("asset", "elevation");
      new StacAdapter().encode(resource, Urn.of(URN+"#band=1"), stac, grid, null, null);
    } finally { server.stop(0); }
    assertArrayEquals(expected, stac.values);
  }
}
