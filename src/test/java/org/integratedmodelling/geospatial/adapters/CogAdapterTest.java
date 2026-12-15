package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpExchange;
import java.awt.image.BufferedImage;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import javax.imageio.ImageWriteParam;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.coverage.grid.io.AbstractGridFormat;
import org.geotools.gce.geotiff.GeoTiffWriteParams;
import org.geotools.gce.geotiff.GeoTiffWriter;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.CRS;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.services.KlabService;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.resources.impl.ResourceImpl;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.components.ComponentRegistry;
import org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer;
import org.integratedmodelling.klab.services.base.BaseService;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CogAdapterTest {
  @BeforeAll static void configure() { ServiceConfiguration.injectInstantiators(); }

  @Test void ellipsoidalProjectionNameMatchesEpsg6933() throws Exception {
    var latLon = CRS.decode("EPSG:4326", true);
    var expected = CRS.findMathTransform(latLon, CRS.decode("EPSG:6933", true));
    var fallback = CRS.findMathTransform(latLon, CogReader.easeGridCrs());
    var point = new double[]{30, 45};
    var standard = new double[2];
    var actual = new double[2];
    expected.transform(point, 0, standard, 0, 1);
    fallback.transform(point, 0, actual, 0, 1);
    assertArrayEquals(standard, actual, 1e-6);
  }

  @Test void numericEntryPointsReadOnlyRangesAndEmitWorldAlignedCells(@TempDir Path temp) throws Exception {
    byte[] tiff = acrossRangeBoundary(tiledTiff(temp.resolve("raster.tif")));
    var transferred = new AtomicLong();
    var fullRequests = new AtomicLong();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    com.sun.net.httpserver.HttpHandler ranges = exchange -> {
      try (exchange) {
        String header = exchange.getRequestHeaders().getFirst("Range");
        if (header == null) {
          fullRequests.incrementAndGet();
          exchange.sendResponseHeaders(400, -1);
          return;
        }
        String[] parts = header.substring("bytes=".length()).split("-");
        int start = Integer.parseInt(parts[0]);
        int end = Math.min(tiff.length - 1, Integer.parseInt(parts[1]));
        int size = end - start + 1;
        exchange.getResponseHeaders().set("ETag", "\"fixture\"");
        exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + tiff.length);
        exchange.sendResponseHeaders(206, size);
        exchange.getResponseBody().write(tiff, start, size);
        transferred.addAndGet(size);
      }
    };
    server.createContext("/raster.tif", ranges);
    var signedRequests = new AtomicLong();
    server.createContext("/private/bucket/", exchange -> {
      var headers = exchange.getRequestHeaders();
      String authorization = headers.getFirst("Authorization");
      boolean catalogue = exchange.getRequestURI().getPath().endsWith("/item.json");
      if (authorization == null || !authorization.matches(
          "AWS4-HMAC-SHA256 Credential=fixture-access/[0-9]{8}/eu-west-1/s3/aws4_request, SignedHeaders=.*"
              + (catalogue ? "" : "range.*") + ", Signature=[0-9a-f]{64}")
          || !"fixture-session".equals(headers.getFirst("X-Amz-Security-Token"))
          || !validSignature(exchange, authorization)) {
        try (exchange) { exchange.sendResponseHeaders(403, -1); }
      } else {
        signedRequests.incrementAndGet();
        if (catalogue) {
          try (exchange) {
            byte[] item = """
                {"type":"Feature","id":"signed","bbox":[10,20,11,21],"assets":{
                  "image":{"href":"raster%20sample.tif","type":"image/tiff; profile=cloud-optimized"}}}
                """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, item.length);
            exchange.getResponseBody().write(item);
          }
        } else ranges.handle(exchange);
      }
    });
    server.createContext("/item.json", exchange -> {
      try (exchange) {
        byte[] item = """
            {"type":"Feature","id":"image","bbox":[10,20,11,21],
             "assets":{"image":{"href":"raster.tif","type":"image/tiff; application=geotiff; profile=cloud-optimized"}}}
            """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, item.length);
        exchange.getResponseBody().write(item);
      }
    });
    server.createContext("/plain.tif", exchange -> {
      try (exchange) { exchange.sendResponseHeaders(200, -1); }
    });
    server.start();
    var host = mock(BaseService.class, RETURNS_DEEP_STUBS);
    when(host.serviceId()).thenReturn("adapter-fixture-resources");
    when(host.serviceType()).thenReturn(KlabService.Type.RESOURCES);
    var registry = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
    try {
      registry.loadExtensions("org.integratedmodelling.geospatial.adapters");
      var registeredCog = registry.getAdapter("cog", null, null);
      var registeredStac = registry.getAdapter("stac", null, null);
      assertNotNull(registeredCog);
      assertNotNull(registeredStac);
      assertTrue(registeredStac.isBatchable());
      var scope = mock(ContextScope.class, invocation -> {
        if (invocation.getMethod().getName().equals("error")) {
          for (Object argument : invocation.getArguments()) {
            if (argument instanceof Throwable failure) throw new AssertionError("Resource adapter failed", failure);
          }
        }
        return RETURNS_DEFAULTS.answer(invocation);
      });
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
      var direct = new ResourceImpl();
      var urn = Urn.of("local:test:rasters:cog");
      direct.setUrn(urn.getUrn());
      direct.getParameters().putAll(Map.of("url", endpoint + "/raster.tif", "nodata", 255));
      var adapter = new CogAdapter();
      assertNotEquals(Notification.Level.Error, adapter.validate(direct, null).getLevel());
      assertEquals(Artifact.Type.NUMBER, registeredCog.resourceType(direct, null));
      assertTrue(registeredCog.validate(direct, scope, ResourceAdapter.Validator.LifecyclePhase.LocalImport));

      var grid = Geometry.create("S2(2,2){bbox=[10.0078125 10.009765625 20.013671875 20.015625],proj=EPSG:4326}");
      double[] expected = {23, 24, Double.NaN, 25};
      transferred.set(0);
      var wire = wire(grid);
      assertTrue(registeredCog.encode(direct, grid, null, null, wire, null, null,
          urn, Parameters.create(), scope));
      assertCells(expected, grid, wire);
      assertTrue(transferred.get() > 0 && transferred.get() < tiff.length / 2,
          () -> "Transferred " + transferred.get() + " of " + tiff.length);

      var stac = new StacAdapter();
      var legacy = new ResourceImpl();
      legacy.setUrn(urn.getUrn());
      legacy.getParameters().putAll(Map.of("cog", endpoint + "/raster.tif", "nodata", 255));
      assertEquals(Artifact.Type.NUMBER, registeredStac.resourceType(legacy, null));
      assertNotEquals(Notification.Level.Error, stac.validate(legacy).getLevel());
      wire = wire(grid);
      assertTrue(registeredStac.encode(legacy, grid, null, null, wire, null, null,
          urn, Parameters.create(), scope));
      assertCells(expected, grid, wire);

      legacy.getParameters().remove("cog");
      legacy.getParameters().putAll(Map.of("collection", endpoint + "/item.json", "asset", "image"));
      assertEquals(Artifact.Type.NUMBER, stac.getType(legacy));
      wire = wire(grid);
      stac.encode(legacy, urn, (Storage.DoubleScanner) wire, grid, null, null);
      assertCells(expected, grid, wire);
      assertEquals(0, fullRequests.get());

      direct.getParameters().put("url", endpoint + "/plain.tif");
      assertEquals(Notification.Level.Error, adapter.validate(direct, null).getLevel());

      var vault = new AdapterVaultFixture(temp.resolve("credentials"), host);
      String credential = vault.save(endpoint + "/private/bucket", "Protected bucket", "s3",
          Map.of("accessKey", "fixture-access", "secretKey", "fixture-secret", "sessionToken", "fixture-session"));
      direct.getParameters().putAll(Map.of("url", "s3://bucket/raster.tif", "s3Endpoint", endpoint + "/private",
          "s3CredentialId", credential, "s3Region", "eu-west-1"));
      var authorized = vault.caller("reader");
      assertTrue(registeredCog.validate(direct, authorized, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      wire = wire(grid);
      assertTrue(registeredCog.encode(direct, grid, null, null, wire, null, null, urn, Parameters.create(), authorized));
      assertCells(expected, grid, wire);
      assertTrue(signedRequests.get() >= 2);

      legacy.getParameters().putAll(Map.of("collection", "s3://bucket/item.json", "s3Endpoint", endpoint + "/private",
          "s3CredentialId", credential, "s3Region", "eu-west-1"));
      assertTrue(registeredStac.validate(legacy, authorized, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      wire = wire(grid);
      assertTrue(registeredStac.encode(legacy, grid, null, null, wire, null, null, urn, Parameters.create(), authorized));
      assertCells(expected, grid, wire);
      long previous = signedRequests.get();
      assertFalse(registeredCog.validate(direct, vault.caller("outsider"), ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      direct.getParameters().put("url", "s3://other/raster.tif");
      assertFalse(registeredCog.validate(direct, authorized, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      assertEquals(previous, signedRequests.get());
    } finally {
      server.stop(0);
      registry.closeOwnedBootstrap();
    }
  }

  private static boolean validSignature(HttpExchange exchange, String authorization) {
    try {
      String[] parts = authorization.split(", ");
      String credentialScope = parts[0].substring(parts[0].indexOf('/') + 1);
      String signedHeaders = parts[1].substring("SignedHeaders=".length());
      var headers = exchange.getRequestHeaders();
      var canonical = new StringBuilder("GET\n").append(exchange.getRequestURI().getRawPath()).append("\n\n");
      for (String name : signedHeaders.split(";")) {
        canonical.append(name).append(':').append(headers.getFirst(name).strip()).append('\n');
      }
      canonical.append('\n').append(signedHeaders).append('\n').append(headers.getFirst("X-Amz-Content-Sha256"));
      var hash = MessageDigest.getInstance("SHA-256").digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
      String toSign = "AWS4-HMAC-SHA256\n" + headers.getFirst("X-Amz-Date") + "\n" + credentialScope
          + "\n" + HexFormat.of().formatHex(hash);
      byte[] key = "AWS4fixture-secret".getBytes(StandardCharsets.UTF_8);
      for (String part : credentialScope.split("/")) key = hmac(key, part);
      String signature = HexFormat.of().formatHex(hmac(key, toSign));
      return parts[2].equals("Signature=" + signature);
    } catch (GeneralSecurityException | RuntimeException error) {
      return false;
    }
  }

  private static byte[] hmac(byte[] key, String value) throws GeneralSecurityException {
    var mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
  }

  private static NumericResourceBuffer wire(Geometry grid) {
    return NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
  }

  private static void assertCells(double[] expected, Geometry grid, NumericResourceBuffer wire) {
    var result = (BaseDataImpl) new SerializingDataBuilder(
        "raster", PublicAdaptersIT.individual(), null, grid, null).build(wire::finish);
    List<Double> cells = result.asInstance().getDoubleData();
    assertArrayEquals(expected, cells.stream().mapToDouble(Double::doubleValue).toArray());
  }

  private static byte[] tiledTiff(Path path) throws Exception {
    var image = new BufferedImage(1024, 1024, BufferedImage.TYPE_BYTE_GRAY);
    var raster = image.getRaster();
    for (int y = 0; y < 1024; y++) {
      for (int x = 0; x < 1024; x++) raster.setSample(x, y, 0, (x + 1024 - y) % 254);
    }
    raster.setSample(9, 1009, 0, 255);
    var coverage = new GridCoverageFactory().create("fixture", image,
        new ReferencedEnvelope(10, 11, 20, 21, CRS.decode("EPSG:4326", true)));
    var writer = new GeoTiffWriter(path.toFile());
    try {
      var params = new GeoTiffWriteParams();
      params.setTilingMode(ImageWriteParam.MODE_EXPLICIT);
      params.setTiling(128, 128);
      var write = AbstractGridFormat.GEOTOOLS_WRITE_PARAMS.createValue();
      write.setValue(params);
      writer.write(coverage, write);
    } finally {
      writer.dispose();
    }
    return Files.readAllBytes(path);
  }

  /** Place a tile offset across two HTTP blocks while leaving the image data in its original position. */
  private static byte[] acrossRangeBoundary(byte[] source) {
    var order = source[0] == 'I' ? ByteOrder.LITTLE_ENDIAN : ByteOrder.BIG_ENDIAN;
    var tiff = ByteBuffer.wrap(source).order(order);
    assertEquals(42, tiff.getShort(2), "Expected a classic TIFF fixture");
    int directory = tiff.getInt(4);
    int entries = Short.toUnsignedInt(tiff.getShort(directory));
    for (int i = 0; i < entries; i++) {
      int entry = directory + 2 + i * 12;
      if (tiff.getShort(entry) != 324) continue;
      assertEquals(4, tiff.getShort(entry + 2), "Expected LONG tile offsets");
      int length = Math.multiplyExact(tiff.getInt(entry + 4), Integer.BYTES);
      assertTrue(length > Integer.BYTES);
      int blockSize = 64 * 1024;
      int moved = (source.length / blockSize + 2) * blockSize - 2;
      var expanded = Arrays.copyOf(source, moved + length);
      System.arraycopy(source, tiff.getInt(entry + 8), expanded, moved, length);
      ByteBuffer.wrap(expanded).order(order).putInt(entry + 8, moved);
      return expanded;
    }
    throw new AssertionError("Fixture has no TileOffsets field");
  }
}
