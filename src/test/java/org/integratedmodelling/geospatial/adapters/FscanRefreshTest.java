package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.*;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.geotools.api.data.SimpleFeatureStore;
import org.geotools.data.collection.ListFeatureCollection;
import org.geotools.data.shapefile.ShapefileDataStore;
import org.geotools.feature.simple.SimpleFeatureBuilder;
import org.geotools.feature.simple.SimpleFeatureTypeBuilder;
import org.geotools.referencing.CRS;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.common.services.ServiceStartupOptions;
import org.integratedmodelling.klab.api.authentication.CRUDOperation;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.KlabAsset;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.scope.UserScope;
import org.integratedmodelling.klab.api.services.KlabService;
import org.integratedmodelling.klab.api.services.Language;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.ResourceInfo;
import org.integratedmodelling.klab.api.services.resources.ResourceSet;
import org.integratedmodelling.klab.api.services.resources.ResourceTransport;
import org.integratedmodelling.klab.api.services.resources.adapters.Adapter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.common.data.Instance;
import org.integratedmodelling.klab.components.ComponentRegistry;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.language.LanguageService;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.utilities.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.io.WKTReader;

class FscanRefreshTest {
  private static final String URN = "local:reader:test:shapefile-boundaries";
  private static final String SMALL = "s2(1){proj=EPSG:4326,bbox=[0 0.5 0 0.5]}";
  private static final String LARGE = "s2(1){proj=EPSG:4326,bbox=[0 8 0 8]}";

  @Test
  void resourcesPublishesOnlyCompleteShapefileIndexes(@TempDir Path temp) throws Exception {
    int port = Integer.getInteger("fscan.test.port", 0);
    assumeTrue(port > 0, "Provide -Dfscan.test.port for the disposable PostGIS fixture");
    ServiceConfiguration.injectInstantiators();
    String authority = "127.0.0.1:" + port + "/fscan_fixture";
    try (var db = DriverManager.getConnection("jdbc:postgresql://" + authority, "postgres", "fscan_fixture_admin");
         var sql = db.createStatement()) {
      sql.execute(Files.readString(Path.of("docs/fscan-postgis.sql")));
      sql.execute("""
          CREATE ROLE fscan_import_reader LOGIN PASSWORD 'fixture_reader';
          CREATE ROLE fscan_import_writer LOGIN PASSWORD 'fixture_writer';
          GRANT USAGE ON SCHEMA fscan TO fscan_import_reader, fscan_import_writer;
          GRANT SELECT ON fscan.features, fscan.active_datasets TO fscan_import_reader;
          GRANT SELECT, INSERT ON fscan.revisions TO fscan_import_writer;
          GRANT INSERT ON fscan.features TO fscan_import_writer;
          """);

      var host = mock(BaseService.class, withSettings().extraInterfaces(ResourcesService.class).defaultAnswer(RETURNS_DEEP_STUBS));
      var service = (ResourcesService) host;
      when(host.serviceType()).thenReturn(KlabService.Type.RESOURCES);
      when(host.serviceId()).thenReturn("fscan-import-fixture");
      when(host.isLocal()).thenReturn(true);
      var startup = ServiceStartupOptions.defaultOptions(KlabService.Type.RESOURCES);
      startup.setDataDir(temp.toFile());
      when(host.startupOptions()).thenReturn(startup);
      var capabilities = mock(ResourcesService.Capabilities.class);
      when(service.capabilities(any())).thenReturn(capabilities);
      when(capabilities.getPermissions()).thenReturn(Set.of(CRUDOperation.CREATE));
      doCallRealMethod().when(host).importAsset(any(), any(), anyString(), any());

      var registry = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
      var previousLanguage = ServiceConfiguration.INSTANCE.getService(Language.class);
      var language = new LanguageService();
      language.setComponentRegistry(registry);
      ServiceConfiguration.INSTANCE.registerService(language, Language.class);
      try {
        registry.loadExtensions("org.integratedmodelling.geospatial.adapters");
        var vault = new AdapterVaultFixture(temp.resolve("credentials"), host);
        String reader = vault.save("https://" + authority, "fixture read", "basic",
            Map.of("username", "fscan_import_reader", "password", "fixture_reader"));
        String writer = vault.save("https://" + authority, "fixture indexing", "basic",
            Map.of("username", "fscan_import_writer", "password", "fixture_writer"));
        var caller = vault.caller("reader");
        var adapter = registry.getAdapter("fscan", null, caller);
        assertNotNull(adapter);

        var catalog = new AtomicReference<Resource>();
        var reject = new AtomicBoolean(false);
        var editable = new AtomicBoolean(true);
        var info = new ResourceInfo();
        when(service.info(eq(URN), eq(KlabAsset.KnowledgeClass.RESOURCE), eq(ResourceInfo.class), any()))
            .thenAnswer(call -> {
              if (catalog.get() == null) return null;
              info.setPermissions(editable.get() ? Set.of(CRUDOperation.UPDATE) : Set.of(CRUDOperation.READ));
              return info;
            });
        doAnswer(call -> catalog.get()).when(service).retrieve(eq(URN), eq(Resource.class), any());
        when(service.submit(any(Resource.class), any(ResourcesService.SubmissionMode.class), any()))
            .thenAnswer(call -> {
              Resource candidate = call.getArgument(0);
              assertTrue(adapter.validate(candidate, caller, ResourceAdapter.Validator.LifecyclePhase.LocalImport));
              if (reject.get()) return List.of(ResourceSet.empty(Notification.error("Fixture catalog veto")));
              assertEquals(catalog.get() == null ? ResourcesService.SubmissionMode.ADD : ResourcesService.SubmissionMode.UPDATE,
                  call.getArgument(1));
              catalog.set(candidate);
              var result = new ResourceSet();
              result.getResources().add(new ResourceSet.Resource(host.serviceId(), URN, "test",
                  candidate.getVersion(), KlabAsset.KnowledgeClass.RESOURCE, candidate.getTimestamp(), false));
              return List.of(result);
            });

        var upload = schema("fscan.shapefiles");
        var refresh = schema("fscan.index");
        var manifest = new LinkedHashMap<String,Object>(Map.of(
            "urn", URN, "database", "postgresql://" + authority, "dataset", "shapefile_refresh", "credentialId", reader,
            "writerCredentialId", writer, "loopbackWithoutTls", true));
        manifest.putAll(Map.of("filesource.import2.name", "regions.shp", "filesource.import2.level", 0,
            "filesource.import2.label", "title", "filesource.import2.id", "key",
            "filesource.import7.name", "areas.shp", "filesource.import7.level", "3",
            "filesource.import7.label", "${title} / ${LEVEL}", "filesource.import7.id", "key"));
        File initial = bundle(temp.resolve("initial"), manifest, "Initial area", false);
        assertSuccess(host.importAsset(upload, upload.asset(initial), Urn.UNDEFINED_URN, caller).get(30, TimeUnit.SECONDS));
        long first = revision(catalog.get());
        var coarse = read(adapter, catalog.get(), caller, LARGE);
        var fine = read(adapter, catalog.get(), caller, SMALL);
        assertEquals("Region", coarse.name());
        assertEquals("Initial area / 3", fine.name());
        assertEquals(7, fine.metadata().get("weight", Integer.class));
        assertEquals("zone", fine.metadata().get("fscan.feature_id"));
        Files.delete(initial.toPath());

        File faulty = bundle(temp.resolve("faulty"), manifest, "Conflicting area", true);
        var failed = host.importAsset(upload, upload.asset(faulty), Urn.UNDEFINED_URN, caller).get(30, TimeUnit.SECONDS);
        assertTrue(Utils.Notifications.hasErrors(failed.getNotifications()));
        try (var rows = sql.executeQuery("SELECT count(*) FROM fscan.revisions WHERE dataset = 'shapefile_refresh'")) {
          assertTrue(rows.next());
          assertEquals(1, rows.getInt(1), "the failed second source rolled back the first source and its revision");
        }
        assertEquals(first, revision(catalog.get()));
        assertEquals("Initial area / 3", read(adapter, catalog.get(), caller, SMALL).name());

        var options = catalog.get().getParameters();
        options.put("filesource.import7.id", "missing");
        try {
          var failedIndex = host.importAsset(refresh, refresh.asset(Map.of("urn", URN)), Urn.UNDEFINED_URN, caller)
              .get(30, TimeUnit.SECONDS);
          assertTrue(Utils.Notifications.hasErrors(failedIndex.getNotifications()));
          assertEquals(first, revision(catalog.get()));
          assertEquals("Initial area / 3", read(adapter, catalog.get(), caller, SMALL).name());
        } finally {
          options.put("filesource.import7.id", "key");
        }

        editable.set(false);
        var denied = host.importAsset(refresh, refresh.asset(Map.of("urn", URN)), Urn.UNDEFINED_URN, caller)
            .get(30, TimeUnit.SECONDS);
        assertTrue(denied == null || Utils.Notifications.hasErrors(denied.getNotifications()));
        assertEquals(first, revision(catalog.get()));
        editable.set(true);

        reject.set(true);
        File replacement = bundle(temp.resolve("replacement"), manifest, "Revised area", false);
        var rejected = host.importAsset(upload, upload.asset(replacement), Urn.UNDEFINED_URN, caller).get(30, TimeUnit.SECONDS);
        assertTrue(Utils.Notifications.hasErrors(rejected.getNotifications()));
        assertEquals(first, revision(catalog.get()));
        assertEquals("Initial area / 3", read(adapter, catalog.get(), caller, SMALL).name());

        reject.set(false);
        assertSuccess(host.importAsset(refresh, refresh.asset(Map.of("urn", URN)), Urn.UNDEFINED_URN, caller)
            .get(30, TimeUnit.SECONDS));
        assertTrue(revision(catalog.get()) > first);
        assertEquals("Initial area / 3", read(adapter, catalog.get(), caller, SMALL).name());

        assertSuccess(host.importAsset(upload, upload.asset(replacement), Urn.UNDEFINED_URN, caller).get(30, TimeUnit.SECONDS));
        var revised = read(adapter, catalog.get(), caller, SMALL);
        assertEquals("Revised area / 3", revised.name());
        assertEquals(fine.identity().getUrn(), revised.identity().getUrn());
      } finally {
        ServiceConfiguration.INSTANCE.registerService(previousLanguage, Language.class);
        registry.closeOwnedBootstrap();
      }
    }
  }

  private static ResourceTransport.Schema schema(String id) {
    return ResourceTransport.INSTANCE.getImportSchemata().get("fscan").stream()
        .filter(schema -> id.equals(schema.getSchemaId())).findFirst().orElseThrow();
  }

  private static void assertSuccess(ResourceSet result) {
    assertNotNull(result);
    assertFalse(Utils.Notifications.hasErrors(result.getNotifications()), () -> result.getNotifications().toString());
    assertEquals(URN, result.getResources().getFirst().getResourceUrn());
  }

  private static long revision(Resource resource) {
    return resource.getParameters().get(FscanIndex.REVISION, Long.class);
  }

  private static Data read(Adapter adapter, Resource resource, Scope scope, String extent) throws Exception {
    var geometry = Geometry.create(extent);
    var individual = PublicAdaptersIT.individual();
    var urn = Urn.of(URN);
    var builder = new SerializingDataBuilder("boundaries", individual, null, geometry, null);
    assertTrue(adapter.encode(resource, geometry, null, builder, null, null, individual, urn,
        Parameters.create(urn.getParameters()), scope));
    var bytes = new ByteArrayOutputStream();
    ((BaseDataImpl) builder.build()).copyTo(bytes);
    var avro = new SpecificDatumReader<Instance>(Instance.class);
    return BaseDataImpl.create(avro.read(null, DecoderFactory.get().binaryDecoder(bytes.toByteArray(), null)),
        List.of()).children().getFirst();
  }

  private static File bundle(Path folder, Map<String, Object> manifest, String label, boolean duplicate) throws Exception {
    Files.createDirectories(folder);
    shape(folder.resolve("regions.shp"), "POLYGON((0 0,8 0,8 8,0 8,0 0))", "region", "Region", false);
    shape(folder.resolve("areas.shp"), "POLYGON((0 0,0.5 0,0.5 0.5,0 0.5,0 0))", "zone", label, duplicate);
    var file = folder.resolve("bundle.zip");
    try (var zip = new ZipOutputStream(Files.newOutputStream(file))) {
      zip.putNextEntry(new ZipEntry("manifest.json"));
      zip.write(FeatureWriter.JSON.writeValueAsBytes(manifest));
      zip.closeEntry();
      try (var files = Files.list(folder)) {
        for (var entry : files.filter(path -> path.getFileName().toString().matches(".*\\.(shp|shx|dbf|prj|cpg)")).toList()) {
          zip.putNextEntry(new ZipEntry(entry.getFileName().toString()));
          Files.copy(entry, zip);
          zip.closeEntry();
        }
      }
    }
    return file.toFile();
  }

  private static void shape(Path file, String wkt, String key, String title, boolean duplicate) throws Exception {
    var store = new ShapefileDataStore(file.toUri().toURL());
    try {
      var type = new SimpleFeatureTypeBuilder();
      type.setName("boundary");
      type.setCRS(CRS.decode("EPSG:4326", true));
      type.add("the_geom", MultiPolygon.class);
      type.add("key", String.class);
      type.add("title", String.class);
      type.add("weight", Integer.class);
      store.createSchema(type.buildFeatureType());
      var source = (SimpleFeatureStore) store.getFeatureSource();
      var polygon = (Polygon) new WKTReader().read(wkt);
      var collection = new ListFeatureCollection(source.getSchema());
      for (int i = 0; i < (duplicate ? 2 : 1); i++) {
        var builder = new SimpleFeatureBuilder(source.getSchema());
        builder.addAll(polygon.getFactory().createMultiPolygon(new Polygon[]{polygon}), key, title, 7);
        collection.add(builder.buildFeature(null));
      }
      source.addFeatures(collection);
    } finally {
      store.dispose();
    }
  }
}
