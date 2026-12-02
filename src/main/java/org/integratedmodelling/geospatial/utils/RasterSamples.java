package org.integratedmodelling.geospatial.utils;

import java.awt.Rectangle;
import java.awt.image.DataBuffer;
import java.util.function.DoublePredicate;
import org.eclipse.imagen.Interpolation;
import org.eclipse.imagen.iterator.RandomIter;
import org.eclipse.imagen.iterator.RandomIterFactory;
import org.geotools.api.coverage.grid.GridCoverage;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.coverage.Category;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridGeometry2D;
import org.geotools.coverage.util.CoverageUtilities;
import org.geotools.referencing.CRS;
import org.geotools.referencing.operation.transform.AffineTransform2D;
import org.geotools.referencing.operation.transform.ConcatenatedTransform;
import org.integratedmodelling.common.knowledge.GeometryRepository;
import org.integratedmodelling.geospatial.adapters.raster.BandMixing.Operation;
import org.integratedmodelling.klab.api.geometry.Geometry;

/** Samples a coverage at k.LAB cell centres. Coordinates are local to the requested partition. */
public final class RasterSamples implements AutoCloseable {
  private final RandomIter pixels;
  private final Rectangle bounds;
  private final MathTransform gridToImage;
  private final double[] point = new double[2];
  private final DoublePredicate[] missing;
  private final int band;
  private final Operation mixer;
  private final Interpolation interpolation;
  private final double[] row, column;

  public RasterSamples(GridCoverage coverage, Geometry geometry, int band, Operation mixer, Double noData) {
    this(coverage, geometry, band, mixer, noData, Interpolation.getInstance(Interpolation.INTERP_NEAREST));
  }

  public RasterSamples(GridCoverage coverage, Geometry geometry, int band, Operation mixer, Double noData,
      Interpolation interpolation) {
    this(coverage, geometry, band, mixer, noData, interpolation, null);
  }

  public RasterSamples(GridCoverage coverage, Geometry geometry, int band, Operation mixer, Double noData,
      Interpolation interpolation, java.util.function.IntFunction<double[]> advertisedNoData) {
    this.interpolation = interpolation;
    row = new double[interpolation.getWidth()];
    column = new double[interpolation.getHeight()];
    var space = GeometryRepository.INSTANCE.scale(geometry).getSpace();
    if (space == null || !space.isRegular() || space.getShape().size() != 2) {
      throw new IllegalArgumentException("Raster conversion requires a regular two-dimensional grid");
    }
    var envelope = Geotools.checkEnvelope(space.getEnvelope());
    double dx = envelope.getWidth() / space.getShape().get(0);
    double dy = envelope.getHeight() / space.getShape().get(1);
    var centres = new AffineTransform2D(dx, 0, 0, dy, envelope.getMinX() + dx / 2, envelope.getMinY() + dy / 2);
    var source = GridGeometry2D.wrap(coverage.getGridGeometry());
    try {
      var toSource = CRS.findMathTransform(envelope.getCoordinateReferenceSystem(),
          source.getCoordinateReferenceSystem2D(), true);
      gridToImage = ConcatenatedTransform.create(ConcatenatedTransform.create(centres, toSource),
          source.getCRSToGrid2D());
    } catch (org.geotools.api.referencing.FactoryException e) {
      throw new IllegalArgumentException("Cannot transform the requested grid to the coverage CRS", e);
    }

    var image = coverage.getRenderedImage();
    bounds = new Rectangle(image.getMinX(), image.getMinY(), image.getWidth(), image.getHeight());
    int bands = image.getSampleModel().getNumBands();
    if (band < 0 || band >= bands) {
      throw new IllegalArgumentException("Band " + band + " outside coverage with " + bands + " bands");
    }
    this.band = band;
    this.mixer = mixer;
    missing = new DoublePredicate[bands];
    for (int i = 0; i < bands; i++) {
      missing[i] = missingValues(coverage, i, bands, noData);
      if (noData == null && advertisedNoData != null) {
        double[] extra = advertisedNoData.apply(i);
        if (image.getSampleModel().getDataType() == DataBuffer.TYPE_FLOAT)
          for (int j = 0; j < extra.length; j++) extra[j] = (float) extra[j];
        if (extra.length > 0) missing[i] = missing[i].or(value -> {
          for (double sentinel : extra) if (value == sentinel) return true;
          return false;
        });
      }
    }
    pixels = RandomIterFactory.create(image, null);
  }

  private static DoublePredicate missingValues(GridCoverage coverage, int band, int bands, Double override) {
    if (override != null) {
      double sentinel = coverage.getRenderedImage().getSampleModel().getDataType() == DataBuffer.TYPE_FLOAT
          ? (double) override.floatValue() : override;
      return value -> value == sentinel;
    }
    var dimension = coverage.getSampleDimension(band);
    var property = coverage instanceof GridCoverage2D grid ? CoverageUtilities.getNoDataProperty(grid) : null;
    // A named NoData category can describe a continuous interval as well as a single value.
    if (dimension instanceof org.geotools.coverage.GridSampleDimension sample && sample.getCategories() != null) {
      for (var category : sample.getCategories()) {
        if (category.getName().equals(Category.NODATA.getName())) {
          var range = category.getRange();
          double min = range.getMinimum(true), max = range.getMaximum(true);
          if (!Double.isNaN(min)) return value -> value >= min && value <= max;
        }
      }
    }
    var sentinels = dimension.getNoDataValues();
    return value -> {
      if (sentinels != null) {
        for (double sentinel : sentinels) if (value == sentinel) return true;
      }
      if (property == null) return false;
      var values = property.getAsArray();
      if (values.length == bands && bands > 1) return value == values[band];
      if (values.length > 1) {
        for (double sentinel : values) if (value == sentinel) return true;
        return false;
      }
      return property.getAsRange().contains(value);
    };
  }

  public double value(long x, long y) {
    point[0] = x;
    point[1] = y;
    try {
      gridToImage.transform(point, 0, point, 0, 1);
    } catch (TransformException e) {
      throw new IllegalArgumentException("Cannot locate raster cell (" + x + ", " + y + ")", e);
    }
    double ix = Math.floor(point[0] + 0.5), iy = Math.floor(point[1] + 0.5);
    if (!bounds.contains(ix, iy)) return Double.NaN;
    if (mixer == null) return sample((int) ix, (int) iy, band);

    double result = 0;
    int count = 0, selected = -1;
    for (int i = 0; i < missing.length; i++) {
      double value = sample((int) ix, (int) iy, i);
      if (Double.isNaN(value)) continue;
      switch (mixer) {
        case SUM_VALUE, AVG_VALUE -> result += value;
        case MIN_VALUE, BAND_MIN_VALUE -> {
          if (count == 0 || value < result) { result = value; selected = i; }
        }
        case MAX_VALUE, BAND_MAX_VALUE -> {
          if (count == 0 || value > result) { result = value; selected = i; }
        }
      }
      count++;
    }
    if (count == 0) return Double.NaN;
    return switch (mixer) {
      case BAND_MIN_VALUE, BAND_MAX_VALUE -> selected;
      case AVG_VALUE -> result / count;
      default -> result;
    };
  }

  private double sample(int x, int y, int band) {
    if (row.length == 1 || point[0] == x && point[1] == y) return pixel(x, y, band);
    int baseX = (int) Math.floor(point[0]), baseY = (int) Math.floor(point[1]);
    float fx = (float) (point[0] - baseX), fy = (float) (point[1] - baseY);
    // Exact rows/columns need only their centre sample. Extend edge pixels inside the
    // coverage footprint, and retain NoData when a contributing neighbour is missing.
    int rows = fy == 0 ? 1 : column.length;
    for (int j = 0; j < rows; j++) {
      int py = fy == 0 ? baseY : Math.clamp(baseY + j - interpolation.getTopPadding(),
          bounds.y, bounds.y + bounds.height - 1);
      if (fx == 0) column[j] = pixel(baseX, py, band);
      else {
        for (int i = 0; i < row.length; i++) {
          int px = Math.clamp(baseX + i - interpolation.getLeftPadding(), bounds.x, bounds.x + bounds.width - 1);
          row[i] = pixel(px, py, band);
        }
        column[j] = interpolation.interpolateH(row, fx);
      }
    }
    return fy == 0 ? column[0] : interpolation.interpolateV(column, fy);
  }

  private double pixel(int x, int y, int band) {
    double value = pixels.getSampleDouble(x, y, band);
    return missing[band].test(value) ? Double.NaN : value;
  }

  @Override
  public void close() {
    pixels.done();
  }
}
