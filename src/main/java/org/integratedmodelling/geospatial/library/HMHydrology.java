package org.integratedmodelling.geospatial.library;

import org.geotools.api.referencing.crs.ProjectedCRS;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.referencing.CRS;
import org.hortonmachine.gears.libs.monitor.IHMProgressMonitor;
import org.hortonmachine.hmachine.modules.demmanipulation.pitfiller.OmsPitfiller;
import org.hortonmachine.hmachine.modules.geomorphology.flow.OmsFlowDirections;
import org.hortonmachine.hmachine.modules.geomorphology.slope.OmsSlope;

/** Whole-grid hydrology. Drainage directions and slope depend on neighbours across shard boundaries. */
final class HMHydrology {
  private HMHydrology() {}
  static GridCoverage2D pitfill(GridCoverage2D dem, IHMProgressMonitor monitor) throws Exception {
    var module = new OmsPitfiller();
    module.pm = monitor; module.inElev = dem; module.process();
    return module.outPit;
  }
  static GridCoverage2D flow(GridCoverage2D pit, IHMProgressMonitor monitor) throws Exception {
    var module = new OmsFlowDirections();
    module.pm = monitor; module.inPit = pit; module.process();
    return module.outFlow;
  }
  static GridCoverage2D slope(GridCoverage2D pit, GridCoverage2D flow, String verticalUnit, IHMProgressMonitor monitor)
      throws Exception {
    if (!CRS.equalsIgnoreMetadata(pit.getCoordinateReferenceSystem2D(), flow.getCoordinateReferenceSystem2D())
        || !pit.getGridGeometry().getGridRange2D().equals(flow.getGridGeometry().getGridRange2D())
        || !pit.getGridGeometry().getGridToCRS2D().equals(flow.getGridGeometry().getGridToCRS2D()))
      throw new IllegalArgumentException("Pit-filled elevation and flow directions must have the same grid");
    if (!(pit.getCoordinateReferenceSystem2D() instanceof ProjectedCRS projected) || verticalUnit == null || verticalUnit.isBlank())
      throw new IllegalArgumentException("Slope needs projected horizontal coordinates and declared elevation units");
    var z = org.geotools.measure.Units.parseUnit(verticalUnit);
    var x = projected.getCoordinateSystem().getAxis(0).getUnit();
    double factor = org.geotools.measure.Units.getConverterToAny(z, x).convert(1.0);
    var module = new OmsSlope();
    // FlowDirections writes -1 at the boundary. OmsSlope 0.11.3 only recognizes the
    // global HM NoData value and NaN before it decodes a D8 direction.
    var normalizedFlow = slopeDirections(flow, monitor);
    try {
      module.pm = monitor;
      module.inPit = pit;
      module.inFlow = normalizedFlow;
      module.process();
    } finally { normalizedFlow.dispose(true); }
    if (factor == 1 || module.outSlope == null) return module.outSlope;
    var raw = module.outSlope;
    try (var values = org.hortonmachine.gears.libs.modules.HMRaster.fromGridCoverage(raw)) {
      var scaled = org.hortonmachine.gears.utils.coverage.CoverageUtilities.createWritableRaster(
          values.getCols(), values.getRows(), Double.class, null, Double.NaN);
      for (int y = 0; y < values.getRows(); y++) {
        if (monitor.isCanceled()) throw new java.util.concurrent.CancellationException();
        for (int xIndex = 0; xIndex < values.getCols(); xIndex++) {
          double v = values.getValue(xIndex, y);
          if (!values.isNovalue(v)) scaled.setSample(xIndex, y, 0, v * factor);
        }
      }
      return org.hortonmachine.gears.utils.coverage.CoverageUtilities.buildCoverageWithNovalue(
          "slope", scaled, values.getRegionMap(), projected, Double.NaN);
    } finally { raw.dispose(true); }
  }

  private static GridCoverage2D slopeDirections(GridCoverage2D flow, IHMProgressMonitor monitor) throws Exception {
    try (var source = org.hortonmachine.gears.libs.modules.HMRaster.fromGridCoverage(flow)) {
      var values = org.hortonmachine.gears.utils.coverage.CoverageUtilities.createWritableRaster(
          source.getCols(), source.getRows(), Double.class, null, Double.NaN);
      for (int y = 0; y < source.getRows(); y++) {
        if (monitor.isCanceled()) throw new java.util.concurrent.CancellationException();
        for (int x = 0; x < source.getCols(); x++) {
          double code = source.getValue(x, y);
          if (source.isNovalue(code)) continue;
          if (!(code == 10 || code >= 1 && code <= 8 && code == Math.rint(code)))
            throw new IllegalArgumentException("Invalid D8 direction " + code + " at " + x + "," + y);
          values.setSample(x, y, 0, code);
        }
      }
      return org.hortonmachine.gears.utils.coverage.CoverageUtilities.buildCoverageWithNovalue(
          "slope directions", values, source.getRegionMap(), flow.getCoordinateReferenceSystem2D(), Double.NaN);
    }
  }
}
