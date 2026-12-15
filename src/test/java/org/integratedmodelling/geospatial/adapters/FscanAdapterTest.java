package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.KlabService;
import org.integratedmodelling.klab.api.services.resources.adapters.Adapter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.common.data.Instance;
import org.integratedmodelling.klab.components.ComponentRegistry;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.utilities.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FscanAdapterTest {
  private static final String RESOURCE = "local:test:boundaries:fscan";
  private static final String SMALL = "s2(1){proj=EPSG:4326,bbox=[0 0.5 0 0.5]}";
  private static final String LARGE = "s2(1){proj=EPSG:4326,bbox=[0 8 0 8]}";

  @Test
  void validatesAndEncodesScaleAwareObjectsFromPostgis(@TempDir Path temp) throws Exception {
    int port = Integer.getInteger("fscan.test.port", 0);
    assumeTrue(port > 0, "Provide -Dfscan.test.port for the disposable PostGIS fixture");
    ServiceConfiguration.injectInstantiators();
    String authority = "127.0.0.1:" + port + "/fscan_fixture";
    try (var admin = DriverManager.getConnection("jdbc:postgresql://" + authority,
        "postgres", "fscan_fixture_admin")) {
      provision(admin);
      var host = mock(BaseService.class, RETURNS_DEEP_STUBS);
      when(host.serviceType()).thenReturn(KlabService.Type.RESOURCES);
      when(host.serviceId()).thenReturn("fscan-fixture");
      var registry = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
      try {
        registry.loadExtensions("org.integratedmodelling.geospatial.adapters");
        var vault = new AdapterVaultFixture(temp.resolve("credentials"), host);
        String credential = vault.save("https://" + authority, "FSCAN read role", "basic",
            Map.of("username", "fscan_reader", "password", "fscan_fixture_reader"));
        var caller = vault.caller("reader");
        var adapter = registry.getAdapter("fscan", null, caller);
        assertNotNull(adapter);
        assertFalse(adapter.isEmbeddable());
        var resource = Resource.builder(RESOURCE).withAdapterType("fscan").withType(Artifact.Type.OBJECT)
            .withGeometry(Geometry.create("s2")).withParameter("database", "postgresql://" + authority)
            .withParameter("dataset", "districts").withParameter("credentialId", credential)
            .withParameter("loopbackWithoutTls", true).build();

        assertTrue(adapter.validate(resource, caller, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
        assertEquals(1L, resource.getMetadata().get("fscan.revision", Long.class));
        assertFalse(adapter.validate(resource, vault.caller("outsider"), ResourceAdapter.Validator.LifecyclePhase.LocalImport));

        var large = query(adapter, resource, caller, LARGE, "");
        assertEquals(List.of("a"), ids(large));
        var small = query(adapter, resource, caller, SMALL, "");
        assertEquals(List.of("fine"), ids(small));
        assertEquals(7, small.getFirst().metadata().get("count"));
        assertEquals(true, small.getFirst().metadata().get("active"));
        assertEquals("007", small.getFirst().metadata().get("code"));
        assertEquals(1L, ((Number) small.getFirst().metadata().get("fscan.revision")).longValue());

        var projected = query(adapter, resource, caller, "s2(1){proj=EPSG:3857,bbox=[0 55659 0 55659]}", "");
        assertEquals(ids(small), ids(projected));
        assertEquals(small.getFirst().identity().getUrn(), projected.getFirst().identity().getUrn());

        assertEquals(List.of("fine"), ids(query(adapter, resource, caller, SMALL, "#coverage&min=0.25")));
        assertEquals(List.of("fine", "sliver"), ids(query(adapter, resource, caller, SMALL, "#coverage")));
        assertEquals(List.of("fine", "sliver", "touch"), ids(query(adapter, resource, caller, LARGE,
            "#coverage&levelPolicy=finer")));
        assertEquals(List.of("a", "z"), ids(query(adapter, resource, caller, SMALL, "#level=0")));
        assertTrue(query(adapter, resource, caller,
            "s2(1){proj=EPSG:4326,bbox=[2.5 3.5 2.5 3.5]}", "#level=2").isEmpty());

        String outside = "s2(1){proj=EPSG:4326,bbox=[20 21 20 21]}";
        var lookup = query(adapter, resource, caller, outside, "#id=local.fine&simplify=false");
        assertEquals(small.getFirst().identity().getUrn(), lookup.getFirst().identity().getUrn());
        assertTrue(query(adapter, resource, caller, outside, "#id=local.fine&intersect=true").isEmpty());
        assertTrue(query(adapter, resource, caller, SMALL, "#id=other.fine").isEmpty());
        String grid = "S2(4,4){proj=EPSG:4326,bbox=[0 0.5 0 0.5]}";
        var buffered = query(adapter, resource, caller, grid, "#id=local.fine&buffer=1&simplify=false");
        var simplified = query(adapter, resource, caller, grid, "#id=local.fine");
        assertTrue(Utils.Space.getStandardizedJTSShape(simplified.getFirst().geometry()).getNumPoints()
            < Utils.Space.getStandardizedJTSShape(lookup.getFirst().geometry()).getNumPoints());
        assertTrue(Utils.Space.getStandardizedJTSShape(buffered.getFirst().geometry()).getArea()
            > Utils.Space.getStandardizedJTSShape(lookup.getFirst().geometry()).getArea());
        var clipped = query(adapter, resource, caller, grid, "#id=local.sliver&intersect=true&simplify=false");
        assertEquals(0.05, Utils.Space.getStandardizedJTSShape(clipped.getFirst().geometry()).getArea(), 1e-8);
        assertRejected(adapter, resource, caller, "#id=local.fine' OR '1'='1");
        assertRejected(adapter, resource, caller, "#dataset=outside");
        assertRejected(adapter, resource, caller, "#coverage&min=NaN");

        assertThrows(SQLException.class, () -> execute(admin, "SELECT fscan.activate_revision('districts', 99)"));
        assertEquals(List.of("fine"), ids(query(adapter, resource, caller, SMALL, "")));
        try (var inFlight = FscanStore.open(resource, caller)) {
          execute(admin, "SELECT fscan.activate_revision('districts', 2)");
          assertEquals(1, inFlight.revision);
          assertEquals("Initial fine", inFlight.byId("local", "fine").getFirst().label());
          var refreshed = query(adapter, resource, caller, SMALL, "");
          assertEquals(small.getFirst().identity().getUrn(), refreshed.getFirst().identity().getUrn());
          assertEquals("Refreshed fine", refreshed.getFirst().name());
          assertEquals(2L, ((Number) refreshed.getFirst().metadata().get("fscan.revision")).longValue());
        }
      } finally {
        registry.closeOwnedBootstrap();
      }
    }
  }

  private static void provision(Connection db) throws Exception {
    execute(db, Files.readString(Path.of("docs/fscan-postgis.sql")));
    execute(db, """
        CREATE ROLE fscan_reader LOGIN PASSWORD 'fscan_fixture_reader';
        GRANT USAGE ON SCHEMA fscan TO fscan_reader;
        GRANT SELECT ON fscan.features, fscan.active_datasets TO fscan_reader;
        INSERT INTO fscan.revisions(dataset, revision) VALUES ('districts',1), ('districts',2), ('outside',1);
        INSERT INTO fscan.features(dataset,revision,source,feature_id,level,label,attributes,geom)
        SELECT dataset, revision, source, id, level, label, '{"count":7,"active":true,"code":"007"}'::jsonb,
               ST_Multi(ST_GeomFromText(wkt,4326))
        FROM (VALUES
          ('districts',1,'local','z',0,'Coarse Z','POLYGON((0 0,8 0,8 8,0 8,0 0))'),
          ('districts',1,'local','a',0,'Coarse A','POLYGON((0 0,8 0,8 8,0 8,0 0))'),
          ('districts',1,'local','fine',1,'Initial fine','POLYGON((0 0,0.2 0,0.5 0,0.5 0.5,0 0.5,0 0))'),
          ('districts',1,'local','sliver',1,'Sliver','POLYGON((0.4 0,0.9 0,0.9 0.5,0.4 0.5,0.4 0))'),
          ('districts',1,'local','touch',1,'Touch','POLYGON((0.5 0,1.1 0,1.1 0.5,0.5 0.5,0.5 0))'),
          ('districts',1,'local','hole',2,'Hole','POLYGON((1 1,5 1,5 5,1 5,1 1),(2 2,2 4,4 4,4 2,2 2))'),
          ('districts',2,'local','fine',1,'Refreshed fine','POLYGON((0 0,0.5 0,0.5 0.5,0 0.5,0 0))'),
          ('outside',1,'other','fine',1,'Unrelated','POLYGON((0 0,0.5 0,0.5 0.5,0 0.5,0 0))')
        ) AS shapes(dataset,revision,source,id,level,label,wkt);
        SELECT fscan.activate_revision('districts', 1);
        SELECT fscan.activate_revision('outside', 1);
        """);
  }

  private static void execute(Connection db, String sql) throws SQLException {
    try (var statement = db.createStatement()) { statement.execute(sql); }
  }

  private static List<Data> query(Adapter adapter, Resource resource, Scope scope, String extent, String fragment)
      throws Exception {
    var geometry = Geometry.create(extent);
    var individual = PublicAdaptersIT.individual();
    var urn = Urn.of(RESOURCE + fragment);
    var builder = new SerializingDataBuilder("boundaries", individual, null, geometry, null);
    assertTrue(adapter.encode(resource, geometry, null, builder, null, null, individual, urn,
        Parameters.create(urn.getParameters()), scope), fragment);
    var bytes = new ByteArrayOutputStream();
    ((BaseDataImpl) builder.build()).copyTo(bytes);
    var avro = new SpecificDatumReader<Instance>(Instance.class);
    return BaseDataImpl.create(avro.read(null, DecoderFactory.get().binaryDecoder(bytes.toByteArray(), null)),
        List.of()).children();
  }

  private static void assertRejected(Adapter adapter, Resource resource, Scope scope, String fragment) {
    var geometry = Geometry.create(SMALL);
    var individual = PublicAdaptersIT.individual();
    var urn = Urn.of(RESOURCE + fragment);
    var builder = new SerializingDataBuilder("boundaries", individual, null, geometry, null);
    assertFalse(adapter.encode(resource, geometry, null, builder, null, null, individual, urn,
        Parameters.create(urn.getParameters()), scope), fragment);
  }

  private static List<String> ids(List<Data> data) {
    return data.stream().map(object -> object.metadata().get("im:source-feature-id", String.class)).toList();
  }
}
