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
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.services.resources.impl.ResourceImpl;
import org.integratedmodelling.klab.common.data.Instance;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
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
