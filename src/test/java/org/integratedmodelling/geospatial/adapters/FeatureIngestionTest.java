package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.sun.net.httpserver.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.scope.UserScope;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.impl.ResourceImpl;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.common.data.Instance;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer;
import org.integratedmodelling.klab.services.base.BaseService;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class FeatureIngestionTest {
  private HttpServer server;
  private String url;
  private final List<String> queries = new ArrayList<>();
  private final Map<String,String> fixtures = new HashMap<>();
  private final Geometry region = Geometry.create("s2(1){proj=EPSG:3857,bbox=[-150000 150000 -150000 150000]}");
  private final Observable individual = mock(Observable.class, RETURNS_DEEP_STUBS);
  @BeforeAll static void configure() { ServiceConfiguration.injectInstantiators(); }
  @BeforeEach void open() throws Exception {
    when(individual.getUrn()).thenReturn("test:Site");
    server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
    server.createContext("/", exchange -> {
      try (exchange) {
        var path = exchange.getRequestURI().getPath();
        String query = exchange.getRequestURI().getQuery();
        queries.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
        if ("/wfs".equals(path)) {
          if (query.contains("GetCapabilities")) path = "/caps";
          else path = query.contains("startIndex") ? "/features2" : "/features";
        }
        byte[] bytes = fixtures.getOrDefault(path,"missing").getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(fixtures.containsKey(path) ? 200 : 404, bytes.length);
        exchange.getResponseBody().write(bytes);
      }
    });
    server.start();
    url = "http://127.0.0.1:" + server.getAddress().getPort();
  }
  @AfterEach void close() { server.stop(0); }
  static String point(String id, int x) {
    return "{\"type\":\"Feature\",\"id\":\"" + id + "\",\"geometry\":{\"type\":\"Point\",\"coordinates\":["+x+",0]},"
        + "\"properties\":{\"count\":8,\"live\":true,\"text\":\"008\",\"nested\":[2,4]}}";
  }
  static String collection(String... features) { return "{\"type\":\"FeatureCollection\",\"features\":["+String.join(",",features)+"]}"; }
  ResourceImpl resource() {
    var r = new ResourceImpl(); r.setUrn("local:test:features:sites"); r.setType(Artifact.Type.OBJECT); return r;
  }

  List<Data> transported(SerializingDataBuilder builder) throws Exception {
    var bytes = new java.io.ByteArrayOutputStream();
    ((BaseDataImpl) builder.build()).copyTo(bytes);
    var reader = new SpecificDatumReader<Instance>(Instance.class);
    var instance = reader.read(null, DecoderFactory.get().binaryDecoder(bytes.toByteArray(), null));
    return BaseDataImpl.create(instance,List.of()).children();
  }
  SerializingDataBuilder output() { return new SerializingDataBuilder("sites", individual, null, region, null); }

  @Test void publicWfsUsesNoCredentialAndPreservesLegacyFilterAndNames(@TempDir Path temp) throws Exception {
    var vault = new AdapterVaultFixture(temp, mock(BaseService.class));
    var caller = vault.caller("reader");
    vault.save(url + "/wfs", "Private access", "key", Map.of("key", "fixture-bearer"));
    assertNull(AdapterCredentials.http(URI.create(url + "/wfs"), caller, null));
    fixtures.put("/caps", """
        <WFS_Capabilities version="1.0.0">
          <FeatureType><Name>test:sites</Name></FeatureType>
        </WFS_Capabilities>
        """);
    fixtures.put("/features", collection(point("a", 0)));
    var resource = resource();
    resource.getParameters().putAll(Map.of("serviceUrl", url + "/wfs", "typeName", "test:sites",
        "wfsVersion", "1.0.0", "filter", "text <> '000'", "nameAttribute", "TEXT"));
    var adapter = new WFSAdapter();
    assertEquals(Notification.Level.Info, adapter.validate(resource, caller).getLevel());
    var output = output();
    adapter.encode(resource, output, region, individual, caller);
    assertEquals("008", transported(output).getFirst().name());
    assertTrue(queries.stream().anyMatch(query -> query.contains("CQL_FILTER=")));
  }

  @Test void protectedWfsAndWcsUseServiceVaultForDiscoveryAndData(@TempDir Path temp) throws Exception {
    var vault = new AdapterVaultFixture(temp.resolve("credentials"), mock(BaseService.class));
    String id = vault.save(url + "/protected", "Geodata", "key", Map.of("key", "fixture-bearer"));
    var caller = vault.caller("reader");
    var requests = new ArrayList<String>();
    byte[] image = StacParityTest.tiff(temp.resolve("coverage.tif"), 2, 4, 6, 8);
    server.createContext("/protected/", exchange -> {
      try (exchange) {
        String header = exchange.getRequestHeaders().getFirst("Authorization");
        if (!"Bearer fixture-bearer".equals(header)) {
          exchange.sendResponseHeaders(401, -1);
          return;
        }
        String request = exchange.getRequestURI().getQuery();
        requests.add(request == null ? exchange.getRequestMethod() : request.toLowerCase(Locale.ROOT));
        byte[] response;
        if (exchange.getRequestURI().getPath().endsWith("/wfs")) {
          response = (request.contains("GetCapabilities")
              ? "<WFS_Capabilities version='2.0.0'><FeatureType><Name>test:sites</Name></FeatureType></WFS_Capabilities>"
              : collection(point("secured", 0))).getBytes(StandardCharsets.UTF_8);
        } else if (exchange.getRequestURI().getPath().endsWith("/gml")) {
          response = "<feature/>".getBytes(StandardCharsets.UTF_8);
        } else if (request.toLowerCase(Locale.ROOT).contains("getcapabilities")) {
          response = """
              <WCS_Capabilities version="1.0.0"><CoverageOfferingBrief><name>fixture</name>
              <lonLatEnvelope><pos>10 20</pos><pos>12 22</pos></lonLatEnvelope>
              </CoverageOfferingBrief></WCS_Capabilities>
              """.getBytes(StandardCharsets.UTF_8);
        } else if (request.contains("DescribeCoverage")) {
          response = """
              <CoverageDescription><Envelope srsName="EPSG:4326"><lowerCorner>10 20</lowerCorner>
                <upperCorner>12 22</upperCorner></Envelope></CoverageDescription>
              """.getBytes(StandardCharsets.UTF_8);
        } else {
          response = image;
        }
        exchange.sendResponseHeaders(200, response.length);
        exchange.getResponseBody().write(response);
      }
    });

    var wfs = new WFSAdapter();
    var features = resource();
    features.getParameters().putAll(Map.of("serviceUrl", url + "/protected/wfs", "typeName", "test:sites", "credentialId", id));
    assertEquals(Notification.Level.Info, wfs.validate(features, caller).getLevel());
    var output = output();
    wfs.encode(features, output, region, individual, caller);
    assertEquals("secured", transported(output).getFirst().metadata().get("im:source-feature-id"));
    assertEquals(Notification.Level.Error, wfs.validate(features, vault.caller("outsider")).getLevel());
    var gml = new WfsHttpClient(AdapterCredentials.http(URI.create(url + "/protected/wfs"), caller, id));
    try (var stream = gml.get(URI.create(url + "/protected/gml").toURL()).getResponseStream()) {
      assertEquals("<feature/>", new String(stream.readAllBytes(), StandardCharsets.UTF_8));
    }

    var wcs = new WCSAdapter();
    var coverage = resource();
    coverage.setType(Artifact.Type.NUMBER);
    coverage.getParameters().putAll(Map.of("serviceUrl", url + "/protected/wcs", "wcsIdentifier", "fixture",
        "wcsVersion", "1.0.0", "credentialId", id));
    assertEquals(Notification.Level.Info, wcs.validateImported(coverage, caller).getLevel());
    var grid = Geometry.create("S2(2,2){bbox=[10 12 20 22],proj=EPSG:4326}");
    var wire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
    wcs.encode(coverage, Urn.of(coverage.getUrn()), (Storage.DoubleScanner) wire, grid, individual, caller);
    var numeric = (BaseDataImpl) new SerializingDataBuilder("pixels", individual, null, grid, null).build(wire::finish);
    assertEquals(List.of(2.0, 4.0, 6.0, 8.0), numeric.asInstance().getDoubleData());
    assertTrue(requests.stream().anyMatch(request -> request.contains("getfeature")));
    assertTrue(requests.stream().anyMatch(request -> request.contains("describecoverage")));
    assertTrue(requests.stream().anyMatch(request -> request.contains("getcoverage")));
    vault.vault.delete(id, vault.administrator);
    assertEquals(Notification.Level.Error, wcs.validateImported(coverage, caller).getLevel());
  }

  @Test void catalogImportKeepsCollectionsSeparateAndResolvesLegacySelectors() throws Exception {
    fixtures.put("/root.json", """
        {"type":"Catalog","id":"root","links":[
          {"rel":"child","href":"alpha/collection.json"},{"rel":"child","href":"beta/collection.json"}]}
        """);
    for (String id : List.of("alpha", "beta")) {
      fixtures.put("/" + id + "/collection.json", """
          {"type":"Collection","id":"%s","title":"Example %s",
            "assets":{"sites":{"href":"sites.geojson","type":"application/geo+json","roles":["data"]}},
            "item_assets":{"declared":{"type":"image/tiff"}},
            "links":[{"rel":"item","href":"item.json"}]}
          """.formatted(id, id));
      fixtures.put("/" + id + "/item.json", """
          {"type":"Feature","id":"same-id","geometry":{"type":"Point","coordinates":[0,0]},
            "assets":{"observed":{"href":"observed.geojson","type":"application/geo+json",
              "tags":[{"count":8,"enabled":true}]}}}
          """);
      fixtures.put("/" + id + "/sites.geojson", collection(point(id + "-direct", 0)));
      fixtures.put("/" + id + "/observed.geojson", collection(point(id + "-observed", 0)));
    }

    var adapter = new StacAdapter();
    var imported = adapter.importCatalog(URI.create(url + "/root.json").toURL(), null);
    assertEquals(Set.of("alpha-items", "alpha-sites", "alpha-declared", "alpha-observed",
        "beta-items", "beta-sites", "beta-declared", "beta-observed"),
        Set.copyOf(imported.stream().map(Resource::getLocalName).toList()));
    assertEquals(2, adapter.importCatalog(URI.create(url + "/root.json#collectionId=alpha&regex=sites").toURL(), null).size());

    var service = mock(ResourcesService.class);
    var scope = mock(UserScope.class, RETURNS_DEEP_STUBS);
    when(scope.getUser().getUsername()).thenReturn("tester");
    when(service.submit(any(Resource.class), eq(ResourcesService.SubmissionMode.ADD), same(scope))).thenReturn(List.of());
    StacAdapter.importCatalog(Parameters.create("url", url + "/root.json", "project", "test",
        "collectionId", "alpha", "regex", "sites"), service, scope);
    var submitted = org.mockito.ArgumentCaptor.forClass(Resource.class);
    verify(service, times(2)).submit(submitted.capture(), eq(ResourcesService.SubmissionMode.ADD), same(scope));
    assertEquals(List.of("local:tester:test:alpha-items", "local:tester:test:alpha-sites"),
        submitted.getAllValues().stream().map(Resource::getUrn).toList());

    var direct = imported.stream().filter(r -> "beta-sites".equals(r.getLocalName())).findFirst().orElseThrow();
    assertEquals(url + "/beta/collection.json", direct.getParameters().get("collection"));
    assertEquals("Example beta", direct.getMetadata().get("stac.title"));
    assertEquals(Artifact.Type.OBJECT, adapter.getType(direct));
    var directOutput = output();
    adapter.encode(direct, Urn.of("local:test:features:beta"), directOutput, null, region, individual, null);
    assertEquals(1, transported(directOutput).size());
    assertTrue(queries.contains("GET /beta/sites.geojson"));
    assertFalse(queries.contains("GET /alpha/sites.geojson"));

    var selected = resource();
    selected.getParameters().putAll(Map.of("catalogUrl", url + "/root.json", "collectionId", "alpha",
        "jsonSelector", "assets.tags[0].count", "jsonValue", "8.0"));
    assertEquals(Artifact.Type.OBJECT, adapter.getType(selected));
    assertNotEquals(org.integratedmodelling.klab.api.services.runtime.Notification.Level.Error,
        adapter.validate(selected).getLevel());
    var output = output();
    adapter.encode(selected, Urn.of(selected.getUrn()), output, null, region, individual, null);
    assertEquals(1, transported(output).size());
    assertTrue(queries.contains("GET /alpha/observed.geojson"));
    assertFalse(queries.contains("GET /beta/observed.geojson"));
    selected.getParameters().put("asset", "sites");
    assertThrows(IllegalArgumentException.class, () -> adapter.getType(selected));
  }

  @Test void geoJsonFileAndPagedWfsProduceTheSameTypedChildren(@TempDir Path temp) throws Exception {
    String one = point("one",0), two = point("two",1), outside = point("outside",25);
    fixtures.put("/caps", "<WFS_Capabilities version='2.0.0'><FeatureTypeList><FeatureType><Name>test:sites</Name></FeatureType></FeatureTypeList></WFS_Capabilities>");
    fixtures.put("/features", collection(one,two));
    fixtures.put("/features2", collection(two,outside).replace("\"features\":","\"numberMatched\":4,\"features\":"));
    var r = resource();
    r.getParameters().putAll(Map.of("serviceUrl",url+"/wfs","typeName","test:sites","pageSize",2));
    var wfs = output();
    new WFSAdapter().encode(r,wfs,region,individual,null);
    var file = temp.resolve("sites.geojson");
    Files.writeString(file, collection(one,two,outside));
    var imported = GeoJsonAdapter.describe(file.toFile());
    assertEquals(Artifact.Type.OBJECT, imported.getType());
    assertEquals(List.of(file.toFile()), imported.getLocalFiles());
    r.setLocalFiles(imported.getLocalFiles());
    var local = output();
    new GeoJsonAdapter().encode(r,local,region,individual,null);
    var wfsChildren = transported(wfs); var localChildren = transported(local);
    assertEquals(2,wfsChildren.size()); assertEquals(2,localChildren.size());
    for (int i=0; i<2; i++) {
      var child = wfsChildren.get(i);
      assertEquals(localChildren.get(i).geometry().encode(),child.geometry().encode());
      assertEquals(8,child.metadata().get("count")); assertEquals(true,child.metadata().get("live"));
      assertEquals("008",child.metadata().get("text")); assertEquals(List.of(2,4),child.metadata().get("nested"));
      assertEquals(i==0 ? "one" : "two",child.metadata().get("im:source-feature-id"));
    }
    assertTrue(queries.stream().anyMatch(q -> q.contains("startIndex=2")));
    assertTrue(queries.stream().anyMatch(q -> q.contains("bbox=") && !q.contains("150000")));
    fixtures.remove("/features");
    assertThrows(java.io.IOException.class,()->new WFSAdapter().encode(r,output(),region,individual,null));
  }

  @Test void stacSearchDistinguishesItemFootprintsFromVectorAssetsAndFiltersTimeAndDuplicates() throws Exception {
    fixtures.put("/catalog", """
        {"type":"Collection","id":"sites","item_assets":{"sites":{"type":"application/geo+json"}},
        "links":[{"rel":"search","href":"/search","method":"POST"}]}""");
    var item = FeatureWriter.JSON.readTree(point("item-one",0));
    ((com.fasterxml.jackson.databind.node.ObjectNode)item.path("properties")).put("datetime","2025-01-03T00:00:00Z");
    ((com.fasterxml.jackson.databind.node.ObjectNode)item).putObject("assets").putObject("sites")
        .put("href","/asset.geojson").put("type","application/geo+json");
    var old = item.deepCopy(); ((com.fasterxml.jackson.databind.node.ObjectNode)old).put("id","old");
    ((com.fasterxml.jackson.databind.node.ObjectNode)old.path("properties")).put("datetime","2020-01-01T00:00:00Z");
    fixtures.put("/search",collection(item.toString(),old.toString()).replace("\"features\":",
        "\"links\":[{\"rel\":\"next\",\"href\":\"/next\"}],\"features\":"));
    fixtures.put("/next",collection(item.toString()));
    fixtures.put("/asset.geojson",collection(point("inside",1),point("outside",10)));
    var r = resource(); r.getParameters().put("collection",url+"/catalog");
    var time = Geometry.create("T0(1){ttype=PHYSICAL,tstart=1735689600000,tend=1736467200000}" + region.encode());
    var adapter = new StacAdapter(); var footprints=output();
    assertEquals(Artifact.Type.OBJECT,adapter.getType(r));
    adapter.encode(r,Urn.of(r.getUrn()),footprints,null,time,individual,null);
    assertEquals(List.of("item-one"),transported(footprints).stream().map(c -> c.metadata().get("im:source-feature-id")).toList());
    r.getParameters().put("asset","sites"); var features=output();
    assertEquals(Artifact.Type.OBJECT,adapter.getType(r));
    adapter.encode(r,Urn.of(r.getUrn()),features,null,time,individual,null);
    assertEquals(List.of("inside"),transported(features).stream().map(c -> c.metadata().get("im:source-feature-id")).toList());
    assertTrue(queries.contains("POST /search")); assertTrue(queries.contains("GET /next"));
  }
}
