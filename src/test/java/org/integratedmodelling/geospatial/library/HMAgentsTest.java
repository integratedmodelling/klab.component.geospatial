package org.integratedmodelling.geospatial.library;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.concurrent.CancellationException;
import org.integratedmodelling.common.knowledge.ConceptImpl;
import org.integratedmodelling.common.knowledge.ObservableImpl;
import org.integratedmodelling.klab.api.actors.RuntimeAgent;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.digitaltwin.Scheduler;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.knowledge.observation.impl.ObservationImpl;
import org.integratedmodelling.klab.api.scope.*;
import org.integratedmodelling.klab.api.services.RuntimeService;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.kactors.AgentScope;
import org.integratedmodelling.klab.runtime.kactors.RuntimeAgentBase;
import org.integratedmodelling.klab.runtime.storage.*;
import org.integratedmodelling.klab.services.scopes.ServiceContextScope;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.ojalgo.array.BufferArray;

class HMAgentsTest {
  @BeforeAll static void configure() { ServiceConfiguration.injectInstantiators(); }

  private static AgentScope caller(ContextScope twin) {
    return new AgentScope(mock(RuntimeAgentBase.class)) {
      public ContextScope getContext() { return twin; }
      public SessionScope getSession() { return twin; }
    };
  }

  static ObservationImpl observation(long id, boolean collective) {
    var concept = new ConceptImpl();
    concept.setUrn(collective ? "test:Sites" : "test:Elevation");
    concept.setName(collective ? "Sites" : "Elevation");
    concept.setCollective(collective);
    concept.getType().add(collective ? SemanticType.SUBJECT : SemanticType.QUALITY);
    var observable = (ObservableImpl) ObservableImpl.promote(concept, null);
    observable.setArtifactType(collective ? Artifact.Type.OBJECT : Artifact.Type.NUMBER);
    var obs = new ObservationImpl();
    obs.setObservable(observable);
    obs.setUrn("test:observation:" + id);
    obs.setId(id);
    obs.setName("source-" + id);
    obs.setResolvedCoverage(1);
    return obs;
  }

  @Test void twinAndSessionReadTheSameCommittedGridAcrossTwoNativeShards() throws Exception {
    var elevation = observation(13, false);
    elevation.setGeometry(Geometry.create("S2(4,3){proj=EPSG:32632,bbox=[500000 500004 4500000 4500003]}"));
    var scope = mock(ServiceContextScope.class, RETURNS_DEEP_STUBS);
    when(scope.getObservation(13)).thenReturn(elevation);
    when(scope.getConfiguration().getPersistence()).thenReturn(Persistence.EXPLICIT_ACTION);
    var manager = mock(StorageManagerImpl.class);
    when(manager.getDoubleBuffer(anyLong())).thenAnswer(c -> BufferArray.R064.make(c.getArgument(0, Long.class)));
    var strategy = new Data.ShardingStrategy(Data.FillCurve.D2_YX, 2, 0, 0, Storage.Type.DOUBLE);
    var storage = new StorageImpl(elevation, strategy, scope, manager);
    when(scope.getDigitalTwin().getStorageManager().getStorage(elevation)).thenReturn(storage);
    try {
      var shards = storage.scan(Scheduler.Event.initialization(), strategy, Storage.DoubleScanner.class, false);
      assertEquals(2, shards.size());
      int index = 0;
      for (var writer : shards) {
        while (writer.hasNext()) { writer.add(index == 3 ? Double.NaN : (double) index); index++; }
        storage.finalizeRun(writer);
      }
      var session = caller(null);
      session.rememberSubmission(elevation, scope);
      for (var actor : List.of(caller(scope), session.withId(2))) {
        try (var raster = HMAgents.Raster.adapt(elevation, actor);
             var normalized = raster.normalize(actor, 100).join()) {
          var summary = raster.summary(actor).join();
          assertEquals(0, summary.get("min")); assertEquals(11, summary.get("max"));
          assertEquals(63, summary.get("sum"));
          var original = raster.image().getRenderedImage().getData();
          var derived = normalized.image().getRenderedImage().getData();
          for (int y = 0; y < 3; y++) for (int x = 0; x < 4; x++) {
            double sample = original.getSampleDouble(x,y,0);
            double result = derived.getSampleDouble(x,y,0);
            if (Double.isNaN(sample)) assertTrue(org.hortonmachine.gears.libs.modules.HMConstants.isNovalue(result));
            else assertEquals(sample * 100 / 11, result, 1e-8);
          }
          assertEquals(63, raster.summary(actor).join().get("sum"));
          try (var contours = raster.contours(actor, 2, 8, 2).join()) { assertTrue(contours.count() > 0); }
        }
      }
      var detached = observation(Observation.QUERY_ID, false);
      detached.setGeometry(elevation.getGeometry());
      detached.getMetadata().put(Metadata.IM_QUERY_SOURCE_IDS, List.of(elevation.getId()));
      session.rememberSubmission(detached, scope);
      try (var query = HMAgents.Raster.adapt(detached, session)) {
        assertEquals(63, query.summary(session).join().get("sum"));
        assertEquals(elevation.getUrn(), query.describe().get("source"));
      }
      detached.getMetadata().put(Metadata.IM_QUERY_SOURCE_IDS, List.of(elevation.getId(), 99L));
      assertThrows(IllegalArgumentException.class, () -> HMAgents.Raster.adapt(detached, session));
      var foreign = caller(mock(ContextScope.class));
      assertThrows(IllegalArgumentException.class, () -> HMAgents.Raster.adapt(elevation, foreign));
      assertThrows(IllegalArgumentException.class, () -> HMAgents.Raster.adapt(Observation.empty(), session));
      elevation.setGeometry(Geometry.create("T1(2)S2(4,3){proj=EPSG:32632,bbox=[500000 500004 4500000 4500003]}"));
      assertThrows(IllegalArgumentException.class, () -> HMAgents.Raster.adapt(elevation, session));
    } finally { storage.close(null); }
  }

  @Test void vectorUsesSelectedMembersAndRetainsIdentityMetadataAndMetricDistance() throws Exception {
    var selected = observation(Observation.QUERY_ID, true);
    var located = observation(24, false);
    located.setGeometry(Geometry.create("s2(1){shape=EPSG:4326 POINT (11 42)}"));
    located.getMetadata().put("population", 12);
    var unlocated = observation(25, false);
    var context = mock(ContextScope.class);
    var runtime = mock(RuntimeService.class);
    when(context.getService(RuntimeService.class)).thenReturn(runtime);
    when(runtime.getMembers(selected, context)).thenReturn(List.of(located, unlocated, located), List.of(), List.of(unlocated));
    var session = caller(null);
    session.rememberSubmission(selected, context);
    try (var vector = HMAgents.Vector.adapt(selected, session);
         var buffer = vector.buffer(session, 100, null).join()) {
      assertEquals(1, vector.count()); assertEquals(1, buffer.count());
      var original = vector.features().features();
      var buffered = buffer.features().features();
      try (original; buffered) {
        var site = original.next(); var polygon = buffered.next();
        assertEquals(site.getID(), polygon.getID());
        assertEquals(24L, polygon.getAttribute("memberId"));
        assertEquals(12, ((java.util.Map<?,?>) polygon.getAttribute("metadata")).get("population"));
        var metric = new org.geotools.data.store.ReprojectingFeatureCollection(buffer.features(),
            org.geotools.referencing.CRS.decode("EPSG:32632", true));
        assertEquals(200, metric.getBounds().getWidth(), 0.5);
      }
      try (var empty = HMAgents.Vector.adapt(selected, session)) { assertEquals(0, empty.count()); }
      assertThrows(IllegalArgumentException.class, () -> HMAgents.Vector.adapt(selected, session));
      var polygon = observation(26, false);
      polygon.setGeometry(Geometry.create("s2(1){shape=EPSG:4326 POLYGON ((10 40&comma;11 40&comma;11 41&comma;10 40))}"));
      when(runtime.getMembers(selected, context)).thenReturn(List.of(located, polygon));
      try (var mixed = HMAgents.Vector.adapt(selected, session); var iterator = mixed.features().features()) {
        assertEquals(2, mixed.count());
        assertInstanceOf(org.locationtech.jts.geom.Point.class, iterator.next().getDefaultGeometry());
        assertInstanceOf(org.locationtech.jts.geom.Polygon.class, iterator.next().getDefaultGeometry());
      }
      var cancelled = mock(RuntimeAgent.Scope.class);
      when(cancelled.isDone()).thenReturn(true);
      assertThrows(CancellationException.class, () -> vector.buffer(cancelled, 100, null).join());
    }
  }
}
