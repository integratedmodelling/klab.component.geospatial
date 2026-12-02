package org.integratedmodelling.geospatial.library;

import java.util.List;
import java.util.concurrent.CancellationException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.hortonmachine.gears.libs.monitor.DummyProgressMonitor;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.digitaltwin.Scheduler;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;
import org.integratedmodelling.klab.api.services.runtime.extension.Library;

/** Explicit model write-back. Runtime owns the output transaction and dependencies. */
@Library(name = "hm.geomorphology", description = "Whole-grid HortonMachine hydrology contextualizers")
public final class HMGeomorphology {
  private HMGeomorphology() {}

  // HMVersion in the published 0.11.3 JAR still describes an older release.
  private static final String HM_VERSION = artifactVersion();

  private static String artifactVersion() {
    var path = "/META-INF/maven/org.hortonmachine/hm-hmachine/pom.properties";
    try (var stream = org.hortonmachine.hmachine.modules.demmanipulation.pitfiller.OmsPitfiller.class.getResourceAsStream(path)) {
      if (stream == null) throw new IllegalStateException("Missing HMachine artifact metadata");
      var artifact = new java.util.Properties();
      artifact.load(stream);
      return java.util.Objects.requireNonNull(artifact.getProperty("version"), "Missing HMachine artifact version");
    } catch (java.io.IOException e) {
      throw new java.io.UncheckedIOException("Cannot read HMachine artifact version", e);
    }
  }

  @KlabFunction(name = "pitfill", description = HMDescriptors.PITFILL,
      geometry = "S2", type = Artifact.Type.NUMBER, split = 1, fillCurve = Data.FillCurve.D2_XY)
  public static void pitfill(@KlabFunction.Input(name = "elevation") Observation elevation,
      @KlabFunction.Output Storage.DoubleScanner output, Observation target, Data.Builder builder, ContextScope scope,
      Scheduler.Event event) throws Exception {
    var monitor = monitor(scope);
    try (var source = HMSnapshot.read(elevation, scope, event, monitor::isCanceled)) {
      write("OmsPitfiller", HMHydrology.pitfill(source.image(), monitor), source.unit(), List.of(source),
          output, target, builder, scope);
    }
  }

  @KlabFunction(name = "flowdirections", description = HMDescriptors.FLOWDIRECTIONS,
      geometry = "S2", type = Artifact.Type.NUMBER, split = 1, fillCurve = Data.FillCurve.D2_XY)
  public static void flowdirections(@KlabFunction.Input(name = "pit") Observation pit,
      @KlabFunction.Output Storage.DoubleScanner output, Observation target, Data.Builder builder, ContextScope scope,
      Scheduler.Event event) throws Exception {
    var monitor = monitor(scope);
    try (var source = HMSnapshot.read(pit, scope, event, monitor::isCanceled)) {
      write("OmsFlowDirections", HMHydrology.flow(source.image(), monitor), "1", List.of(source),
          output, target, builder, scope);
    }
  }

  @KlabFunction(name = "slope", description = HMDescriptors.SLOPE,
      geometry = "S2", type = Artifact.Type.NUMBER, split = 1, fillCurve = Data.FillCurve.D2_XY)
  public static void slope(@KlabFunction.Input(name = "pit") Observation pit, @KlabFunction.Input(name = "flow") Observation flow,
      @KlabFunction.Output Storage.DoubleScanner output, Observation target, Data.Builder builder, ContextScope scope,
      Scheduler.Event event) throws Exception {
    var monitor = monitor(scope);
    try (var dem = HMSnapshot.read(pit, scope, event, monitor::isCanceled);
         var direction = HMSnapshot.read(flow, scope, event, monitor::isCanceled)) {
      write("OmsSlope", HMHydrology.slope(dem.image(), direction.image(), dem.unit(), monitor), "1",
          List.of(dem, direction), output, target, builder, scope);
    }
  }

  private static DummyProgressMonitor monitor(ContextScope scope) {
    return new DummyProgressMonitor() {
      @Override public boolean isCanceled() { return scope.isInterrupted() || Thread.currentThread().isInterrupted(); }
      @Override public void worked(int units) { if (isCanceled()) throw new CancellationException(); }
    };
  }

  private static void write(String module, GridCoverage2D image, String unit, List<HMSnapshot> inputs,
      Storage.DoubleScanner output,
      Observation target, Data.Builder builder, ContextScope scope) {
    if (image == null) {
      if (scope.isInterrupted() || Thread.currentThread().isInterrupted()) throw new CancellationException();
      throw new IllegalStateException(module + " produced no coverage");
    }
    try {
      var targetUnit = target.getObservable().getUnit();
      String requested = targetUnit == null ? "" : targetUnit.toString();
      if (!requested.equals(unit) && !(requested.isEmpty() && unit.equals("1")))
        throw new IllegalArgumentException(module + " produces " + unit + " but the target requires " + requested);
      Geotools.coverageToState(target, image, output, null, xy -> {
        if (scope.isInterrupted() || Thread.currentThread().isInterrupted()) throw new CancellationException();
        return true;
      }, scope);
      builder.activityMetadata("hm:module", module);
      builder.activityMetadata("hm:version", HM_VERSION);
      builder.activityMetadata("hm:sources", inputs.stream().map(input -> input.source().getUrn()).toList());
      builder.activityMetadata("hm:source-revisions", inputs.stream().map(HMSnapshot::revision).toList());
      builder.activityMetadata("hm:unit", unit);
    } finally { image.dispose(true); }
  }
}
