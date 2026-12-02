package org.integratedmodelling.geospatial.library;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.concurrent.CompletionException;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.referencing.CRS;
import org.hortonmachine.gears.libs.modules.HMRaster;
import org.hortonmachine.gears.libs.monitor.DummyProgressMonitor;
import org.hortonmachine.gears.utils.RegionMap;
import org.hortonmachine.gears.utils.coverage.CoverageUtilities;
import org.hortonmachine.hmachine.modules.demmanipulation.pitfiller.OmsPitfiller;
import org.hortonmachine.hmachine.modules.geomorphology.flow.OmsFlowDirections;
import org.hortonmachine.hmachine.modules.geomorphology.slope.OmsSlope;
import org.integratedmodelling.klab.api.actors.RuntimeAgent;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.junit.jupiter.api.Test;

class HMHydrologyTest {
  static GridCoverage2D terrain() throws Exception {
    var values = new double[9][9];
    for (int row = 0; row < 9; row++)
      for (int column = 0; column < 9; column++) values[row][column] = 150 - 3 * column - row;
    values[4][4] = 50;
    values[0][0] = Double.NaN;
    return CoverageUtilities.buildCoverageWithNovalue("basin", values,
        RegionMap.fromBoundsAndGrid(500000, 500090, 4500000, 4500090, 9, 9),
        CRS.decode("EPSG:32632", true), true, Double.NaN);
  }

  private static void sameCells(GridCoverage2D expected, GridCoverage2D actual, double factor) throws Exception {
    assertEquals(expected.getGridGeometry().getGridRange2D(), actual.getGridGeometry().getGridRange2D());
    assertEquals(expected.getGridGeometry().getGridToCRS2D(), actual.getGridGeometry().getGridToCRS2D());
    int valid = 0;
    try (var a = HMRaster.fromGridCoverage(expected); var b = HMRaster.fromGridCoverage(actual)) {
      for (int row = 0; row < a.getRows(); row++) for (int column = 0; column < a.getCols(); column++) {
        double source = a.getValue(column, row), result = b.getValue(column, row);
        assertEquals(a.isNovalue(source), b.isNovalue(result), column + "," + row);
        if (!a.isNovalue(source)) {
          valid++;
          assertEquals(source * factor, result, 1e-8);
        }
      }
    }
    assertTrue(valid > 0);
  }

  @Test void actorChainMatchesNativeModulesAndConvertsElevationUnits() throws Exception {
    var nativePit = new OmsPitfiller();
    var nativeFlow = new OmsFlowDirections();
    var nativeSlope = new OmsSlope();
    var monitor = new DummyProgressMonitor();
    var dem = terrain();
    var caller = mock(RuntimeAgent.Scope.class);
    var context = mock(ContextScope.class);
    when(context.getId()).thenReturn("hydrology-twin");
    var source = new HMAgents.Source(HMAgentsTest.observation(27, false), context, "revision-27", "m", List.of());
    try (var raster = new HMAgents.Raster(dem, source, caller)) {
      nativePit.pm = monitor; nativePit.inElev = dem; nativePit.process();
      nativeFlow.pm = monitor; nativeFlow.inPit = nativePit.outPit; nativeFlow.process();
      // The reference slope accepts NaN for missing directions. The preceding native module
      // reserves -1. Construct the reference mask independently from the actor implementation.
      var directions = new double[9][9];
      var d8 = nativeFlow.outFlow.getRenderedImage().getData();
      for (int y=0; y<9; y++) for (int x=0; x<9; x++) {
        double code = d8.getSampleDouble(x,y,0);
        directions[y][x] = code == -1 ? Double.NaN : code;
      }
      nativeSlope.inFlow = CoverageUtilities.buildCoverageWithNovalue("reference directions", directions,
          CoverageUtilities.getRegionParamsFromGridCoverage(dem), dem.getCoordinateReferenceSystem2D(), true, Double.NaN);
      nativeSlope.pm = monitor; nativeSlope.inPit = nativePit.outPit; nativeSlope.process();
      try (var pit = raster.pitfill(caller).join(); var flow = pit.flowdirections(caller).join();
           var slope = pit.slope(caller, flow).join()) {
        sameCells(nativePit.outPit, pit.image(), 1);
        sameCells(nativeFlow.outFlow, flow.image(), 1);
        sameCells(nativeSlope.outSlope, slope.image(), 1);
        assertTrue(pit.image().getRenderedImage().getData().getSampleDouble(4,4,0) > 50);
        assertEquals(50, raster.image().getRenderedImage().getData().getSampleDouble(4,4,0));
        assertEquals("revision-27", slope.describe().get("revision"));
        assertEquals("1", slope.describe().get("unit"));
        var feet = HMHydrology.slope(nativePit.outPit, nativeFlow.outFlow, "ft", monitor);
        try { sameCells(nativeSlope.outSlope, feet, 0.3048); } finally { feet.dispose(true); }
        var other = mock(ContextScope.class);
        when(other.getId()).thenReturn("second-twin");
        try (var foreign = new HMAgents.Raster(terrain(),
            new HMAgents.Source(source.observation(), other, "rev", "1", List.of()), caller)) {
          assertInstanceOf(IllegalArgumentException.class,
              assertThrows(CompletionException.class, () -> pit.slope(caller, foreign).join()).getCause());
        }
      }
    } finally {
      if (nativeSlope.outSlope != null) nativeSlope.outSlope.dispose(true);
      if (nativeSlope.inFlow != null) nativeSlope.inFlow.dispose(true);
      if (nativeFlow.outFlow != null) nativeFlow.outFlow.dispose(true);
      if (nativePit.outPit != null) nativePit.outPit.dispose(true);
    }
  }
}
