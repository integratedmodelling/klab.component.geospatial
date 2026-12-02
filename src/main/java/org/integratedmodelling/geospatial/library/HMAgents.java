package org.integratedmodelling.geospatial.library;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.data.simple.SimpleFeatureCollection;
import org.hortonmachine.gears.libs.modules.HMRaster;
import org.hortonmachine.gears.modules.r.normalizer.OmsRasterNormalizer;
import org.hortonmachine.gears.modules.r.summary.OmsRasterSummary;
import org.hortonmachine.gears.modules.v.contoursextractor.OmsContourExtractor;
import org.integratedmodelling.klab.api.actors.RuntimeAgent;
import org.integratedmodelling.klab.api.knowledge.SemanticType;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.services.RuntimeService;
import org.integratedmodelling.klab.api.services.runtime.extension.*;

@Library(name = "hm", description = "HortonMachine operations on spatial observations")
public class HMAgents {
  record Source(Observation observation, ContextScope context, String revision, String unit, List<String> operations) {
    Source derived(String operation, String outputUnit) {
      var history = new ArrayList<>(operations);
      history.add(operation);
      return new Source(observation, context, revision, outputUnit, List.copyOf(history));
    }
  }

  private static ContextScope context(Observation observation, RuntimeAgent.Scope caller) {
    if (caller.isDone()) throw new CancellationException("Actor scope has closed");
    if (observation == null || observation.isEmpty() || !(observation.getResolvedCoverage() > 0))
      throw new IllegalArgumentException("Expected a resolved observation");
    return caller.contextFor(observation);
  }

  @Actor(name = "raster", description = "A committed numeric grid snapshot backed by HMRaster")
  public static class Raster implements AutoCloseable {
    private static final java.util.concurrent.atomic.AtomicLong sequence = new java.util.concurrent.atomic.AtomicLong();
    private final long order = sequence.incrementAndGet();
    private final Source source;
    private GridCoverage2D coverage;
    private HMRaster raster;
    private Runnable releaseOwnership = () -> {};

    Raster(GridCoverage2D coverage, Source source, RuntimeAgent.Scope caller) {
      this.coverage = java.util.Objects.requireNonNull(coverage, "Missing HM raster output");
      this.source = source;
      try {
        this.raster = HMRaster.fromGridCoverage(coverage);
      } catch (RuntimeException failure) {
        coverage.dispose(true);
        throw failure;
      }
      releaseOwnership = HMOperation.own(caller, this::close);
    }

    @AgentAdapter
    public static Raster adapt(Observation observation, RuntimeAgent.Scope caller) {
      var scope = context(observation, caller);
      var snapshot = HMSnapshot.read(observation, scope, null, caller::isDone);
      var origin = new Source(snapshot.source(), scope, snapshot.revision(), snapshot.unit(), List.of());
      return new Raster(snapshot.image(), origin, caller);
    }

    synchronized GridCoverage2D image() {
      if (raster == null) throw new IllegalStateException("Raster handle is closed");
      return coverage;
    }

    @Verb(name = "summary", executionType = Verb.Type.SUPPLIER, returns = Map.class,
        description = HMDescriptors.SUMMARY)
    public CompletableFuture<Map<String, Double>> summary(RuntimeAgent.Scope caller) {
      return HMOperation.submit(caller, monitor -> {
        synchronized (this) {
          var model = new OmsRasterSummary();
          model.pm = monitor;
          model.inRaster = image();
          model.printToConsole = false;
          model.process();
          return Map.of("min", model.outMin, "max", model.outMax, "mean", model.outMean,
              "sdev", model.outSdev, "range", model.outRange, "sum", model.outSum);
        }
      });
    }

    @Verb(name = "normalize", executionType = Verb.Type.SUPPLIER, producesAgent = "hm.raster",
        description = HMDescriptors.NORMALIZE)
    public CompletableFuture<Raster> normalize(RuntimeAgent.Scope caller,
        @Verb.Argument(name = "max", description = "Positive upper bound") Number max) {
      return HMOperation.submit(caller, monitor -> {
        double upper = max.doubleValue();
        if (!(upper > 0) || !Double.isFinite(upper)) throw new IllegalArgumentException("Expected a finite positive maximum");
        synchronized (this) {
          var model = new OmsRasterNormalizer();
          model.pm = monitor;
          model.inRaster = image();
          model.pNValue = upper;
          model.doSetnovalues = false;
          model.process();
          return new Raster(model.outRaster, source.derived("normalize(" + upper + ")", "1"), caller);
        }
      });
    }

    @Verb(name = "contours", executionType = Verb.Type.SUPPLIER, producesAgent = "hm.vector",
        description = HMDescriptors.CONTOURS)
    public CompletableFuture<Vector> contours(RuntimeAgent.Scope caller,
        @Verb.Argument(name = "min", description = "First level") Number min,
        @Verb.Argument(name = "max", description = "Last level") Number max,
        @Verb.Argument(name = "interval", description = "Positive level spacing") Number interval) {
      return HMOperation.submit(caller, monitor -> {
        double first = min.doubleValue(), last = max.doubleValue(), step = interval.doubleValue();
        if (!Double.isFinite(first) || !Double.isFinite(last) || !Double.isFinite(step)
            || last < first || step <= 0 || first + step == first || (last - first) / step > 10000)
          throw new IllegalArgumentException("Invalid contour levels or more than 10001 levels");
        synchronized (this) {
          var model = new OmsContourExtractor();
          model.pm = monitor;
          model.inCoverage = image();
          model.pMin = first;
          model.pMax = last;
          model.pInterval = step;
          model.process();
          monitor.check();
          return new Vector(model.outGeodata, source.derived("contours(" + first + "," + last + "," + step + ")", source.unit()), caller);
        }
      });
    }

    @Verb(name = "pitfill", executionType = Verb.Type.SUPPLIER, producesAgent = "hm.raster",
        description = HMDescriptors.PITFILL)
    public CompletableFuture<Raster> pitfill(RuntimeAgent.Scope caller) {
      return HMOperation.submit(caller, monitor -> {
        synchronized (this) {
          var result = HMHydrology.pitfill(image(), monitor);
          return new Raster(result, source.derived("pitfill", source.unit()), caller);
        }
      });
    }

    @Verb(name = "flowdirections", executionType = Verb.Type.SUPPLIER, producesAgent = "hm.raster",
        description = HMDescriptors.FLOWDIRECTIONS)
    public CompletableFuture<Raster> flowdirections(RuntimeAgent.Scope caller) {
      return HMOperation.submit(caller, monitor -> {
        synchronized (this) {
          var result = HMHydrology.flow(image(), monitor);
          return new Raster(result, source.derived("flowdirections", "1"), caller);
        }
      });
    }

    @Verb(name = "slope", executionType = Verb.Type.SUPPLIER, producesAgent = "hm.raster",
        description = HMDescriptors.SLOPE)
    public CompletableFuture<Raster> slope(RuntimeAgent.Scope caller,
        @Verb.Argument(name = "flow", requiresAgent = "hm.raster", description = "Aligned flow-direction raster") Raster flow) {
      return HMOperation.submit(caller, monitor -> {
        if (flow == null || !java.util.Objects.equals(source.context().getId(), flow.source.context().getId()))
          throw new IllegalArgumentException("Slope inputs must belong to the same digital twin");
        // Close may run concurrently, and two invocations may acquire the same inputs in opposite order.
        var first = order <= flow.order ? this : flow;
        var second = first == this ? flow : this;
        synchronized (first) {
          synchronized (second) {
            var result = HMHydrology.slope(image(), flow.image(), source.unit(), monitor);
            return new Raster(result, source.derived("slope(flow=" + flow.source.observation().getUrn()
                + "@" + flow.source.revision() + " " + flow.source.operations() + ")", "1"), caller);
          }
        }
      });
    }

    @Verb(name = "describe", returns = Map.class, description = "Report the snapshot source, storage revision, unit and processing history")
    public synchronized Map<String,Object> describe() {
      var image = image();
      return Map.of("source", source.observation().getUrn(), "revision", source.revision(), "unit", source.unit(),
          "columns", raster.getCols(), "rows", raster.getRows(), "crs", image.getCoordinateReferenceSystem2D().getName().toString(),
          "operations", source.operations());
    }

    @Override @Verb(name = "close", description = "Release this raster snapshot")
    public synchronized void close() {
      if (raster == null) return;
      try { raster.close(); }
      catch (Exception e) { throw new IllegalStateException("Failed to close HMRaster", e); }
      finally { releaseOwnership.run(); raster = null; coverage.dispose(true); coverage = null; }
    }
  }

  @Actor(name = "vector", description = "A snapshot of spatial features in a declared coordinate reference system")
  public static class Vector implements AutoCloseable {
    private final Source source;
    private SimpleFeatureCollection features;
    private Runnable releaseOwnership = () -> {};

    Vector(SimpleFeatureCollection features, Source source, RuntimeAgent.Scope caller) {
      this.features = HMFeatures.bounded(features);
      this.source = source;
      releaseOwnership = HMOperation.own(caller, this::close);
    }

    @AgentAdapter
    public static Vector adapt(Observation observation, RuntimeAgent.Scope caller) {
      var scope = context(observation, caller);
      var semantics = observation.getObservable();
      if (!semantics.getSemantics().isCollective() || !(semantics.is(SemanticType.SUBJECT) || semantics.is(SemanticType.AGENT)))
        throw new IllegalArgumentException("hm.vector requires a collective of subjects or agents");
      var members = scope.getService(RuntimeService.class).getMembers(observation, scope);
      var features = HMFeatures.members(members, scope, caller);
      return new Vector(features, new Source(observation, scope, "", "", List.of()), caller);
    }

    synchronized SimpleFeatureCollection features() {
      if (features == null) throw new IllegalStateException("Vector handle is closed");
      return features;
    }

    @Verb(name = "count", returns = Number.class, description = "Count the spatial features")
    public synchronized int count() { return features().size(); }

    @Verb(name = "buffer", executionType = Verb.Type.SUPPLIER, producesAgent = "hm.vector",
        description = HMDescriptors.BUFFER)
    public CompletableFuture<Vector> buffer(RuntimeAgent.Scope caller,
        @Verb.Argument(name = "distance", description = "Buffer distance in metres") Number distance,
        @Verb.Argument(name = "workingCrs", optional = true, description = "Projected working CRS for the buffer") String workingCrs) {
      return HMOperation.submit(caller, monitor -> {
        synchronized (this) {
          var output = HMFeatures.buffer(features(), distance.doubleValue(), workingCrs, monitor);
          return new Vector(output, source.derived("buffer(" + distance + " m)", source.unit()), caller);
        }
      });
    }

    @Override @Verb(name = "close", description = "Release this feature snapshot")
    public synchronized void close() { releaseOwnership.run(); features = null; }
  }
}
