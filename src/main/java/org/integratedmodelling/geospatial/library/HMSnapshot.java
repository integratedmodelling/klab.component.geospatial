package org.integratedmodelling.geospatial.library;

import java.awt.image.DataBuffer;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import org.geotools.coverage.grid.GridCoverage2D;
import org.hortonmachine.gears.libs.modules.HMConstants;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.digitaltwin.Scheduler;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.SemanticType;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.runtime.storage.StorageReads;

/** A single lossless snapshot assembled across every native shard by the Runtime read planner. */
record HMSnapshot(GridCoverage2D image, Observation source, String revision, String unit) implements AutoCloseable {
  static HMSnapshot read(Observation observation, ContextScope scope, Scheduler.Event requested, BooleanSupplier cancelled) {
    if (observation == null || observation.getGeometry() == null || observation.getObservable() == null)
      throw new IllegalArgumentException("Expected a numeric observation with a grid");
    if (cancelled.getAsBoolean()) throw new CancellationException();
    var observable = observation.getObservable();
    if (!observable.is(SemanticType.QUALITY) || observable.getArtifactType() != Artifact.Type.NUMBER)
      throw new IllegalArgumentException("hm.raster requires a numeric quality");
    var grid = observation.getGeometry().dimension(Geometry.Dimension.Type.SPACE);
    if (grid == null || !grid.isRegular() || grid.getDimensionality() != 2 || grid.getShape().size() != 2)
      throw new IllegalArgumentException("hm.raster requires a regular two-dimensional grid");
    long cells = Math.multiplyExact(grid.getShape().get(0), grid.getShape().get(1));
    if (cells <= 0 || cells > Long.getLong("klab.hm.maxRasterCells", 16L * 1024 * 1024))
      throw new IllegalArgumentException("Raster snapshot exceeds the cell budget: " + cells);
    var event = StorageReads.event(observation, requested);
    if (scope.getDigitalTwin() == null || scope.getDigitalTwin().getStorageManager() == null)
      throw new IllegalArgumentException("hm.raster needs access to committed storage in the producing Runtime");
    try (var read = StorageReads.open(observation, scope, event, Data.FillCurve.D2_XY, Storage.DoubleScanner.class)) {
      var image = Geotools.stateToCoverage(observation, read.scanners().getFirst(), DataBuffer.TYPE_DOUBLE,
        Float.NaN, false, scope, value -> {
          if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) throw new CancellationException();
          if (((Number) value).doubleValue() == HMConstants.doubleNovalue)
            throw new IllegalArgumentException("Valid sample collides with HortonMachine's reserved NoData value " + value);
          return value;
        });

      if (cancelled.getAsBoolean()) {
        image.dispose(true);
        throw new CancellationException();
      }
      return new HMSnapshot(image, StorageReads.source(observation, scope), read.description().sourceRevision(),
          observable.getUnit() == null ? "" : observable.getUnit().toString());
    }
  }

  @Override public void close() { image.dispose(true); }
}
