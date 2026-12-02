package org.integratedmodelling.geospatial.library;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.StringReader;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.eclipse.emf.ecore.*;
import org.eclipse.xtext.parser.IParser;
import org.integratedmodelling.common.runtime.actors.AgentImpl;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.digitaltwin.*;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.knowledge.impl.WorldviewImpl;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.lang.kactors.KActorsBehavior;
import org.integratedmodelling.klab.api.lang.kim.impl.*;
import org.integratedmodelling.klab.api.scope.*;
import org.integratedmodelling.klab.api.services.*;
import org.integratedmodelling.klab.api.services.resolver.ResolutionConstraint;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.components.ComponentRegistry;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.kactors.compiler.AgentCompiler;
import org.integratedmodelling.klab.runtime.kactors.compiler.runtime.AgentRegistry;
import org.integratedmodelling.klab.runtime.language.*;
import org.integratedmodelling.klab.runtime.storage.*;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.services.scopes.ServiceContextScope;
import org.integratedmodelling.languages.*;
import org.integratedmodelling.languages.api.ParsedObject;
import org.integratedmodelling.languages.kActors.Behavior;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.ojalgo.array.BufferArray;

/** Run after package. Resolution is supplied by the fixture. The archive, scripts and storage are real. */
class GeospatialComponentIT {
  @Test void packagedActorsRunInTwinAndSession(@TempDir Path temp) throws Exception {
    ServiceConfiguration.injectInstantiators();
    Path archive = Path.of(System.getProperty("geospatial.component.archive",
        "target/klab.component.geospatial-component-1.0-SNAPSHOT.jar"));
    assertTrue(Files.isRegularFile(archive), "Run the package phase first");
    var host = mock(BaseService.class, RETURNS_DEEP_STUBS);
    when(host.serviceId()).thenReturn("hm-fixture-runtime");
    when(host.serviceType()).thenReturn(KlabService.Type.RUNTIME);
    var registry = ComponentRegistry.ownedBootstrap(host, null, temp.resolve("components"));
    try {
      var installed = registry.installComponent(archive.toFile(), null);
      assertNotNull(installed.getFirst(), () -> installed.getSecond().getNotifications().toString());
      registry.loadExtensions("org.integratedmodelling.klab.runtime.libraries");
      var resolver = AgentCompiler.componentResolver(registry);
      for (String actor : List.of("hm.raster", "hm.vector", "core.context"))
        assertNotNull(resolver.resolveActor(actor, null), actor);
      var context = mock(ServiceContextScope.class, RETURNS_DEEP_STUBS);
      var session = mock(SessionScope.class, RETURNS_DEEP_STUBS);
      when(session.getUser().getUsername()).thenReturn("hydrologist");
      when(session.createContext(any(DigitalTwin.Configuration.class))).thenReturn(context);
      doReturn(session).when(context).getParentScope(Scope.Type.SESSION, SessionScope.class);
      doReturn(context).when(context).withResolutionConstraints(any(ResolutionConstraint[].class));
      when(context.getConfiguration().getPersistence()).thenReturn(Persistence.EXPLICIT_ACTION);
      var elevation = HMAgentsTest.observation(101, false);
      elevation.setGeometry(Geometry.create("S2(3,2){proj=EPSG:32632,bbox=[500000 500003 4500000 4500002]}"));
      when(context.getObservation(101)).thenReturn(elevation);
      var reasoner = mock(Reasoner.class);
      doReturn(reasoner).when(context).getService(Reasoner.class);
      when(reasoner.resolveObservable(anyString())).thenReturn(elevation.getObservable());
      var runtime = mock(RuntimeService.class);
      doReturn(runtime).when(context).getService(RuntimeService.class);
      doReturn(runtime).when(session).getService(RuntimeService.class);
      when(runtime.submit(any(Observation.class), same(context))).thenReturn(CompletableFuture.completedFuture(elevation));
      var manager = mock(StorageManagerImpl.class);
      when(manager.getDoubleBuffer(anyLong())).thenAnswer(c -> BufferArray.R064.make(c.getArgument(0, Long.class)));
      var strategy = new Data.ShardingStrategy(Data.FillCurve.D2_YX, 2, 0, 0, Storage.Type.DOUBLE);
      var storage = new StorageImpl(elevation, strategy, context, manager);
      when(context.getDigitalTwin().getStorageManager().getStorage(elevation)).thenReturn(storage);
      try {
        int value = 0;
        for (var writer : storage.scan(Scheduler.Event.initialization(), strategy, Storage.DoubleScanner.class, false)) {
          while (writer.hasNext()) writer.add(++value == 3 ? Double.NaN : value);
          storage.finalizeRun(writer);
        }
        var env = AgentCompiler.runtimeEnvironment(resolver, null);
        for (boolean twin : List.of(true, false)) {
          String id = twin ? "twin" : "session";
          var result = temp.resolve(id + ".txt");
          var definition = parse("""
              %s tests.hm.%s
                "Adapt a resolved elevation and compute both snapshots."
                version 1.0
                using core.context as context, core.file as file, core.strings as strings
              action main:
                ctx <- %s
                elevation <- ctx.submit({{geography:Elevation}})
                raster <- elevation as hm.raster
                original <- raster.summary()
                normalized <- raster.normalize(10)
                derived <- normalized.summary()
                report <- strings.concat(original, derived)
                file.write("%s", report)
              """.formatted(twin ? "behavior" : "script", id,
                  twin ? "context.current()" : "context.new(\"fixture\")", result.toString().replace('\\', '/')));
          var request = new AgentImpl();
          request.setBehaviorUrn(definition.getUrn());
          var agent = AgentRegistry.INSTANCE.getOrCreateAgent(request, definition, twin ? context : session, env.validator(), env.resolver());
          assertTrue(agent.isViable(), () -> agent.getNotifications().toString());
          try {
            assertTrue(agent.start(), () -> agent.getNotifications().toString());
            // An emitter's start returns while its supplier chain is still running.
            var deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(25);
            while ((!Files.isRegularFile(result) || Files.size(result) == 0) && System.nanoTime() < deadline)
              Thread.sleep(25);
            assertTrue(Files.isRegularFile(result), () -> agent.getNotifications().toString());
            var stats = Files.readString(result);
            assertTrue(stats.contains("sum=18.0"), stats);
            assertTrue(stats.contains("max=10.0"), stats);
          } finally { agent.stop(); }
        }
        verify(runtime, times(2)).submit(any(Observation.class), same(context));
      } finally { storage.close(null); }
    } finally { registry.closeOwnedBootstrap(); }
  }

  private static KActorsBehavior parse(String source) {
    var ontology = new KimOntologyImpl();
    ontology.setUrn("geography");
    var elevation = new KimConceptStatementImpl();
    elevation.setUrn("Elevation");
    elevation.setNamespace("geography");
    elevation.setType(EnumSet.of(SemanticType.LENGTH, SemanticType.QUALITY, SemanticType.OBSERVABLE));
    ontology.setStatements(List.of(elevation));
    var worldview = new WorldviewImpl();
    worldview.setOntologies(List.of(ontology));
    var parser = new KActorsStandaloneSetup().createInjectorAndDoEMFRegistration().getInstance(IParser.class);
    var parsed = parser.parse(new StringReader(source));
    var errors = new ArrayList<String>();
    parsed.getSyntaxErrors().forEach(e -> errors.add(e.getSyntaxErrorMessage().getMessage() + " at " + e.getText()));
    assertFalse(parsed.hasSyntaxErrors(), errors.toString());
    var syntax = new BehaviorSyntaxImpl((Behavior) parsed.getRootASTElement(), new WorldviewValidationScope(worldview)) {
      protected void logWarning(ParsedObject target, EObject object, EStructuralFeature feature, String message) {}
      protected void logError(ParsedObject target, EObject object, EStructuralFeature feature, String message) { fail(message); }
    };
    var notifications = new ArrayList<Notification>();
    var behavior = LanguageAdapter.INSTANCE.adaptBehavior(syntax, "fixture", notifications, 1);
    assertTrue(notifications.stream().noneMatch(n -> n.getLevel().severity >= Notification.Level.Error.severity),
        notifications::toString);
    return behavior;
  }
}
