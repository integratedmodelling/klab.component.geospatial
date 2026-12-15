package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.KlabService;
import org.integratedmodelling.klab.api.services.resources.adapters.Adapter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.components.ComponentRegistry;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer;
import org.integratedmodelling.klab.services.base.BaseService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OpenEOAdapterTest {
  private static final String GRAPH = """
      {"inputs":{"process_id":"load_collection","arguments":{"id":{"from_parameter":"collection"},
        "spatial_extent":{"from_parameter":"aoi"},"temporal_extent":{"from_parameter":"dates"}}},
       "save":{"process_id":"save_result","arguments":{"data":{"from_node":"inputs"},"format":"GTiff"},"result":true}}
      """;
  private static final String CAPABILITIES = """
      {"api_version":"1.2.0","endpoints":[
        {"path":"/result","methods":["POST"]},{"path":"/validation","methods":["POST"]},
        {"path":"/jobs","methods":["POST","GET"]},{"path":"/jobs/{job_id}","methods":["GET"]},
        {"path":"/jobs/{job_id}/results","methods":["POST","GET","DELETE"]}]}
      """;
  private static final String TOKEN = "oidc/fixture/fixture-access-token";
  private static final Urn URN = Urn.of("local:reader:test:openeo-raster");

  @Test void synchronousResourceBindsContextAndTransportsLightGraph(@TempDir Path temp) throws Exception {
    ServiceConfiguration.injectInstantiators();
    byte[] tiff = StacParityTest.tiff(temp.resolve("output.tif"), 2, 4, 6, 8);
    var invalid = new AtomicBoolean();
    var request = new AtomicReference<JsonNode>();
    var validation = new AtomicReference<JsonNode>();
    var calls = new AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/openeo/", exchange -> {
      try (exchange) {
        if (!authorized(exchange)) return;
        switch (exchange.getRequestURI().getPath()) {
          case "/openeo/" -> json(exchange, CAPABILITIES);
          case "/openeo/validation" -> {
            validation.set(FeatureWriter.JSON.readTree(exchange.getRequestBody()));
            json(exchange, "{\"errors\":[]}");
          }
          case "/openeo/result" -> {
            calls.incrementAndGet();
            request.set(FeatureWriter.JSON.readTree(exchange.getRequestBody()));
            if (invalid.get()) json(exchange, "{\"message\":\"invalid raster\"}");
            else tiff(exchange, tiff);
          }
          default -> exchange.sendResponseHeaders(404, -1);
        }
      }
    });
    server.start();
    var host = host();
    var registry = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
    try {
      registry.loadExtensions("org.integratedmodelling.geospatial.adapters");
      var vault = new AdapterVaultFixture(temp.resolve("credentials"), host);
      String endpoint = endpoint(server);
      String credential = vault.save(endpoint, "openEO fixture", "key", Map.of("key", TOKEN));
      var caller = vault.caller("reader");
      var adapter = registry.getAdapter("openeo", null, caller);
      assertNotNull(adapter);
      assertFalse(adapter.isEmbeddable());
      var resource = resource(endpoint, credential);
      assertTrue(adapter.validate(resource, caller, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      assertFalse(adapter.validate(resource, vault.caller("outsider"), ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      var invocation = new Invocation(resource);
      assertTrue(invocation.encode(adapter, Urn.of(URN.getUrn() + "#arg.collection=sentinel"), caller));
      invocation.assertRaster();
      JsonNode graph = request.get().path("process").path("process_graph");
      assertEquals(graph, validation.get().path("process_graph"));
      var inputs = graph.path("inputs").path("arguments");
      assertEquals("sentinel", inputs.path("id").asText());
      assertEquals(10, inputs.path("spatial_extent").path("west").asDouble(), 1e-10);
      assertEquals("2025-01-02T00:00:00Z", inputs.path("temporal_extent").path(0).asText());
      var display = FeatureWriter.JSON.readTree(invocation.data().metadata().get(OpenEOProcess.METADATA, String.class));
      assertEquals("inputs", display.path("graph").path("edges").path(0).path("source").asText());
      assertFalse(display.toString().contains("sentinel"));
      assertFalse(display.toString().contains(TOKEN));
      assertEquals(display.toString(), resource.getMetadata().get(OpenEOProcess.METADATA, String.class));
      assertEquals(1, calls.get());

      invalid.set(true);
      invocation = new Invocation(resource);
      assertFalse(invocation.encode(adapter, URN, caller));
      assertEquals(0, invocation.wire.position());

      resource.getParameters().put("processGraph", """
          {"loop":{"process_id":"add","arguments":{"x":{"from_node":"loop"},"y":1},"result":true}}
          """);
      assertFalse(adapter.validate(resource, caller, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      assertEquals(2, calls.get());

      invalid.set(false);
      resource.getParameters().remove("processGraph");
      resource.getParameters().putAll(Map.of("processId", "load_collection", "arguments", "{\"id\":\"default\"}",
          "space.bbox", "spatial_extent", "time.extent", "temporal_extent"));
      assertTrue(adapter.validate(resource, caller, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
      var named = new Invocation(resource);
      assertTrue(named.encode(adapter, Urn.of(URN.getUrn() + "#arg.id=sentinel"), caller));
      named.assertRaster();
      JsonNode namedGraph = request.get().path("process").path("process_graph");
      assertEquals("sentinel", namedGraph.path("call").path("arguments").path("id").asText());
      assertEquals("load_collection", namedGraph.path("call").path("process_id").asText());
      assertEquals("GTiff", namedGraph.path("save").path("arguments").path("format").asText());
    } finally {
      server.stop(0);
      registry.closeOwnedBootstrap();
    }
  }

  @Test void batchJobsSurviveRestartAndReconcileAnUncertainSubmission(@TempDir Path temp) throws Exception {
    ServiceConfiguration.injectInstantiators();
    byte[] image = StacParityTest.tiff(temp.resolve("output.tif"), 2, 4, 6, 8);
    var jobs = new AtomicInteger();
    var starts = new AtomicInteger();
    var downloads = new AtomicInteger();
    var wrongAsset = new AtomicInteger();
    var cancellations = new AtomicInteger();
    var finished = new AtomicBoolean();
    var ambiguous = new AtomicBoolean();
    var loseStartResponse = new AtomicBoolean();
    var scopeStatus = new AtomicReference<>(Scope.Status.STARTED);
    var cancelDuringPoll = new AtomicBoolean();
    var title = new AtomicReference<>("");
    var state = new AtomicReference<>("created");
    var assets = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    assets.createContext("/coverage.tif", exchange -> {
      try (exchange) {
        if (exchange.getRequestHeaders().getFirst("Authorization") != null) {
          exchange.sendResponseHeaders(403, -1);
        } else {
          downloads.incrementAndGet();
          tiff(exchange, image);
        }
      }
    });
    assets.start();
    String assetUrl = "http://127.0.0.1:" + assets.getAddress().getPort() + "/coverage.tif?signature=fixture";
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/openeo/", exchange -> {
      try (exchange) {
        if (!authorized(exchange)) return;
        switch (exchange.getRequestURI().getPath()) {
          case "/openeo/" -> json(exchange, CAPABILITIES);
          case "/openeo/validation" -> json(exchange, "{\"errors\":[]}");
          case "/openeo/jobs" -> {
            if (exchange.getRequestMethod().equals("POST")) {
              jobs.incrementAndGet();
              title.set(FeatureWriter.JSON.readTree(exchange.getRequestBody()).path("title").asText());
              state.set("created");
              if (!ambiguous.get()) exchange.getResponseHeaders().set("OpenEO-Identifier", "fixture");
              exchange.sendResponseHeaders(201, -1);
            } else if (exchange.getRequestURI().getQuery() == null) {
              json(exchange, "{\"jobs\":[],\"links\":[{\"rel\":\"next\",\"href\":\"?page=2\"}]}");
            } else {
              json(exchange, "{\"jobs\":[{\"id\":\"fixture\",\"title\":\"" + title.get() + "\"}]}");
            }
          }
          case "/openeo/jobs/fixture" -> {
            String status = state.get();
            if ("running".equals(status) && cancelDuringPoll.get()) scopeStatus.set(Scope.Status.INTERRUPTED);
            if ("running".equals(status) && finished.get()) status = "finished";
            json(exchange, "{\"status\":\"" + status + "\"}");
          }
          case "/openeo/jobs/fixture/results" -> {
            if (exchange.getRequestMethod().equals("POST")) {
              starts.incrementAndGet();
              state.set("running");
              exchange.sendResponseHeaders(loseStartResponse.get() ? 503 : 202, -1);
            } else if (exchange.getRequestMethod().equals("DELETE")) {
              cancellations.incrementAndGet();
              state.set("canceled");
              exchange.sendResponseHeaders(204, -1);
            } else json(exchange, """
                {"assets":{"other":{"href":"/openeo/other.tif","type":"image/tiff"},
                           "coverage":{"href":"%s","type":"image/tiff"}}}
                """.formatted(assetUrl));
          }
          case "/openeo/other.tif" -> {
            wrongAsset.incrementAndGet();
            exchange.sendResponseHeaders(404, -1);
          }
          default -> exchange.sendResponseHeaders(404, -1);
        }
      }
    });
    server.start();
    var host = host();
    var vault = new AdapterVaultFixture(temp.resolve("credentials"), host);
    String endpoint = endpoint(server);
    String credential = vault.save(endpoint, "openEO fixture", "key", Map.of("key", TOKEN));
    var resource = resource(endpoint, credential);
    resource.getParameters().putAll(Map.of("execution", "batch", "timeoutSeconds", 2, "resultAsset", "coverage"));
    var options = new org.integratedmodelling.common.services.ServiceStartupOptions();
    options.setDataDir(temp.resolve("service-data").toFile());
    options.setServiceType(KlabService.Type.RESOURCES);
    when(host.startupOptions()).thenReturn(options);
    try {
      var first = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
      try {
        first.loadExtensions("org.integratedmodelling.geospatial.adapters");
        var caller = vault.caller("reader");
        var adapter = first.getAdapter("openeo", null, caller);
        assertTrue(adapter.validate(resource, caller, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
        var pending = new Invocation(resource);
        assertFalse(pending.encode(adapter, URN, caller));
        assertEquals(0, pending.wire.position());
        assertEquals(1, jobs.get());
        assertEquals(1, starts.get());
      } finally { first.closeOwnedBootstrap(); }

      finished.set(true);
      resource.getParameters().put("timeoutSeconds", 10);
      // Reconstruct the registry, service scope and vault facade with the same service data root.
      var restartedHost = host();
      when(restartedHost.startupOptions()).thenReturn(options);
      var restartedVault = new AdapterVaultFixture(temp.resolve("credentials"), restartedHost);
      var restarted = ComponentRegistry.ownedBootstrap(restartedHost, null, temp.resolve("restarted-components"));
      try {
        restarted.loadExtensions("org.integratedmodelling.geospatial.adapters");
        var caller = restartedVault.caller("reader");
        when(caller.getStatus()).thenAnswer(invocation -> scopeStatus.get());
        var adapter = restarted.getAdapter("openeo", null, caller);
        var restored = new Invocation(resource);
        assertTrue(restored.encode(adapter, URN, caller));
        restored.assertRaster();
        assertEquals(1, jobs.get());
        assertEquals(1, starts.get());
        assertEquals(1, downloads.get());
        assertEquals(0, wrongAsset.get());

        ambiguous.set(true);
        var second = Urn.of(URN.getUrn() + "#batchRunId=second");
        var uncertain = new Invocation(resource);
        assertFalse(uncertain.encode(adapter, second, caller));
        assertEquals(0, uncertain.wire.position());
        assertEquals(2, jobs.get());
        assertEquals(1, starts.get());
        var reconciled = new Invocation(resource);
        assertTrue(reconciled.encode(adapter, second, caller));
        reconciled.assertRaster();
        assertEquals(2, jobs.get());
        assertEquals(2, starts.get());

        ambiguous.set(false);
        finished.set(false);
        cancelDuringPoll.set(true);
        var third = Urn.of(URN.getUrn() + "#batchRunId=third");
        var cancelled = new Invocation(resource);
        assertFalse(cancelled.encode(adapter, third, caller));
        assertEquals(0, cancelled.wire.position());
        assertEquals(1, cancellations.get());
        scopeStatus.set(Scope.Status.STARTED);
        assertFalse(new Invocation(resource).encode(adapter, third, caller));
        assertEquals(3, jobs.get());
        assertEquals(3, starts.get());

        cancelDuringPoll.set(false);
        loseStartResponse.set(true);
        var fourth = Urn.of(URN.getUrn() + "#batchRunId=fourth");
        assertFalse(new Invocation(resource).encode(adapter, fourth, caller));
        assertEquals(4, starts.get());
        finished.set(true);
        var afterLostStart = new Invocation(resource);
        assertTrue(afterLostStart.encode(adapter, fourth, caller));
        afterLostStart.assertRaster();
        assertEquals(4, jobs.get());
        assertEquals(4, starts.get());
      } finally { restarted.closeOwnedBootstrap(); }
    } finally {
      server.stop(0);
      assets.stop(0);
    }
  }

  static Resource resource(String endpoint, String credential) {
    return Resource.builder(URN.getUrn()).withType(Artifact.Type.NUMBER).withAdapterType("openeo")
        .withParameter("serviceUrl", endpoint).withParameter("credentialId", credential)
        .withParameter("processGraph", GRAPH).withParameter("arguments", "{\"collection\":\"default-collection\"}")
        .withParameter("space.bbox", "aoi").withParameter("time.extent", "dates").build();
  }

  static BaseService host() {
    var host = mock(BaseService.class, RETURNS_DEEP_STUBS);
    when(host.serviceType()).thenReturn(KlabService.Type.RESOURCES);
    when(host.serviceId()).thenReturn("openeo-fixture");
    return host;
  }

  static String endpoint(HttpServer server) {
    return "http://127.0.0.1:" + server.getAddress().getPort() + "/openeo/";
  }

  static boolean authorized(HttpExchange exchange) throws IOException {
    if (("Bearer " + TOKEN).equals(exchange.getRequestHeaders().getFirst("Authorization"))) return true;
    exchange.sendResponseHeaders(401, -1);
    return false;
  }

  static void json(HttpExchange exchange, String value) throws IOException {
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    bytes(exchange, value.getBytes(StandardCharsets.UTF_8));
  }

  static void tiff(HttpExchange exchange, byte[] value) throws IOException {
    exchange.getResponseHeaders().set("Content-Type", "image/tiff");
    bytes(exchange, value);
  }

  private static void bytes(HttpExchange exchange, byte[] value) throws IOException {
    exchange.sendResponseHeaders(200, value.length);
    exchange.getResponseBody().write(value);
  }

  static final class Invocation {
    final Resource resource;
    final Geometry geometry = Geometry.create("T0(1){ttype=PHYSICAL,tstart=1735776000000,tend=1736208000000}"
        + "S2(2,2){bbox=[10 12 20 22],proj=EPSG:4326}");
    final NumericResourceBuffer wire = NumericResourceBuffer.create(geometry, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
    final org.integratedmodelling.klab.api.knowledge.Observable observable = PublicAdaptersIT.individual();
    final SerializingDataBuilder builder = new SerializingDataBuilder("raster", observable, null, geometry, null);

    Invocation(Resource resource) { this.resource = resource; }

    boolean encode(Adapter adapter, Urn urn, Scope scope) {
      return adapter.encode(resource, geometry, null, builder, wire, null, observable, urn,
          Parameters.create(urn.getParameters()), scope);
    }

    BaseDataImpl data() { return (BaseDataImpl) builder.build(wire::finish); }

    void assertRaster() { assertEquals(List.of(2.0, 4.0, 6.0, 8.0), data().asInstance().getDoubleData()); }
  }
}
