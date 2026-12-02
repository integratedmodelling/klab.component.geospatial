package org.integratedmodelling.geospatial.utils;

import java.awt.image.*;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import org.eclipse.imagen.RasterFactory;
import org.eclipse.imagen.iterator.RandomIterFactory;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.coverage.GridSampleDimension;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.metadata.iso.citation.Citations;
import org.geotools.referencing.CRS;
import org.integratedmodelling.common.knowledge.GeometryRepository;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.data.mediation.classification.DataKey;
import org.integratedmodelling.klab.api.exceptions.KlabIllegalArgumentException;
import org.integratedmodelling.klab.api.exceptions.KlabUnimplementedException;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Concept;
import org.integratedmodelling.klab.api.knowledge.observation.Observation;
import org.integratedmodelling.klab.api.knowledge.observation.scale.space.*;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.runtime.scale.space.EnvelopeImpl;

/**
 * Conversion between k.LAB spatial partitions and GeoTools coverages.
 */
public class Geotools {

  static Map<Concept, Integer> conceptMap = new HashMap<>();
  static GridCoverageFactory rasterFactory = new GridCoverageFactory();

  //  /**
  //   * Create a {@link GridCoverage2D} from an observation. The geometry and storage are validated
  // in advance.
  //   */
  //  public static GridCoverage2D wrapStateInFloatCoverage(
  //      Observation state,
  //      Scheduler.Event locator,
  //      Float noDataValue,
  //      Function<Object, Object> transformation) {
  //
  //    var grid =
  //
  // GeometryRepository.INSTANCE.scale(state.getGeometry()).getSpace().as(Tile.class).getGrid();
  //    int width = (int) grid.getXCells();
  //    int height = (int) grid.getYCells();
  //    ComponentSampleModel sm =
  //        new ComponentSampleModel(DataBuffer.TYPE_FLOAT, width, height, 1, width, new int[] {0});
  //    DataBuffer db = new ReadonlyStateFloatBuffer(state, locator, null, width * height,
  // noDataValue);
  //    Raster raster = Raster.createRaster(sm, db, null);
  //
  //    FloatRasterWrapper ri = new FloatRasterWrapper(raster);
  //    double west = grid.getEnvelope().getMinX();
  //    double south = grid.getEnvelope().getMinY();
  //    double east = grid.getEnvelope().getMaxX();
  //    double north = grid.getEnvelope().getMaxY();
  //    CoordinateReferenceSystem crs =
  //        ((ProjectionImpl) grid.getProjection()).getCoordinateReferenceSystem();
  //    ReferencedEnvelope writeEnvelope = new ReferencedEnvelope(crs, west, south, east - west,
  // north - south);
  //    GridCoverageFactory factory = CoverageFactoryFinder.getGridCoverageFactory(null);
  //
  //    GridCoverage2D coverage = factory.create("stateraster", ri, writeEnvelope);
  //    return coverage;
  //  }

  //  /**
  //   * Get a float coverage matching the grid found in the passed scale, using file-mapped
  // storage.
  //   *
  //   * @param state
  //   * @return
  //   */
  //  public static GridCoverage2D getTemporaryFloatStorage(Geometry scale) {
  //
  //    var grid = GeometryRepository.INSTANCE.scale(scale).getSpace().as(Tile.class).getGrid();
  //    int width = (int) grid.getXCells();
  //    int height = (int) grid.getYCells();
  //    ComponentSampleModel sm =
  //        new ComponentSampleModel(DataBuffer.TYPE_FLOAT, width, height, 1, width, new int[] {0});
  //    DataBuffer db =
  //        new StorageFloatBuffer(
  //            new FileMappedStorage<Float>(scale, Float.class),
  //            scale,
  //            scale.initialization(),
  //            null,
  //            width * height,
  //            Float.NaN);
  //    Raster raster = Raster.createRaster(sm, db, null);
  //
  //    FloatRasterWrapper ri = new FloatRasterWrapper(raster);
  //    double west = grid.getEnvelope().getMinX();
  //    double south = grid.getEnvelope().getMinY();
  //    double east = grid.getEnvelope().getMaxX();
  //    double north = grid.getEnvelope().getMaxY();
  //    CoordinateReferenceSystem crs =
  //        ((ProjectionImpl) grid.getProjection()).getCoordinateReferenceSystem();
  //    ReferencedEnvelope writeEnvelope = new ReferencedEnvelope(crs, west, south, east - west,
  // north - south);
  //    GridCoverageFactory factory = CoverageFactoryFinder.getGridCoverageFactory(null);
  //
  //    GridCoverage2D coverage = factory.create("stateraster", ri, writeEnvelope);
  //    return coverage;
  //  }

  //  /**
  //   * Get an integer coverage matching the grid found in the passed scale, using file-mapped
  // storage.
  //   *
  //   * @param state
  //   * @return
  //   */
  //  public static GridCoverage2D getTemporaryIntStorage(Geometry scale) {
  //
  //    var grid = GeometryRepository.INSTANCE.scale(scale).getSpace().as(Tile.class).getGrid();
  //    int width = (int) grid.getXCells();
  //    int height = (int) grid.getYCells();
  //    ComponentSampleModel sm =
  //        new ComponentSampleModel(DataBuffer.TYPE_INT, width, height, 1, width, new int[] {0});
  //    DataBuffer db =
  //        new StorageIntBuffer(
  //            new FileMappedStorage<Integer>(scale, Integer.class),
  //            scale,
  //            scale.initialization(),
  //            null,
  //            width * height,
  //            Integer.MIN_VALUE);
  //    Raster raster = Raster.createRaster(sm, db, null);
  //
  //    FloatRasterWrapper ri = new FloatRasterWrapper(raster);
  //    double west = grid.getEnvelope().getMinX();
  //    double south = grid.getEnvelope().getMinY();
  //    double east = grid.getEnvelope().getMaxX();
  //    double north = grid.getEnvelope().getMaxY();
  //    CoordinateReferenceSystem crs =
  //        ((ProjectionImpl) grid.getProjection()).getCoordinateReferenceSystem();
  //    ReferencedEnvelope writeEnvelope = new ReferencedEnvelope(crs, west, south, east - west,
  // north - south);
  //    GridCoverageFactory factory = CoverageFactoryFinder.getGridCoverageFactory(null);
  //
  //    GridCoverage2D coverage = factory.create("stateraster", ri, writeEnvelope);
  //    return coverage;
  //  }

  public static GridCoverage2D stateToCoverage(
      Observation state, Storage.DoubleScanner scanner, ContextScope scope, boolean addKey) {
    return stateToCoverage(state, scanner, DataBuffer.TYPE_DOUBLE, Float.NaN, scope, addKey);
  }

  public static GridCoverage2D stateToCoverage(
      Observation state,
      Storage.Scanner scanner,
      int type,
      Float noDataValue,
      ContextScope scope,
      boolean addKey) {
    return stateToCoverage(state, scanner, type, noDataValue, addKey, scope, null);
  }

  /**
   * Make a coverage from a k.LAB grid space.
   *
   * @param name a name for the coverage
   * @param grid any grid space
   * @param type use {@link DataBuffer} constants
   * @return the opened coverage ready for writing into
   */
  public static GridCoverage2D makeCoverage(String name, Grid grid, int type, Object noDataValue) {
    /*
     * build a coverage.
     *
     * TODO use a raster of the appropriate type - for now there is apparently a bug in geotools
     * that makes it work only with float.
     */

    WritableRaster raster =
        RasterFactory.createBandedRaster(
            type, (int) grid.getXCells(), (int) grid.getYCells(), 1, null);

    if (noDataValue instanceof Integer) {
      int ii = (Integer) noDataValue;
      for (int x = 0; x < grid.getXCells(); x++) {
        for (int y = 0; y < grid.getYCells(); y++) {
          raster.setSample(x, y, 0, ii);
        }
      }
    } else if (noDataValue instanceof Float) {
      float ii = (Float) noDataValue;
      for (int x = 0; x < grid.getXCells(); x++) {
        for (int y = 0; y < grid.getYCells(); y++) {
          raster.setSample(x, y, 0, ii);
        }
      }
    } else if (noDataValue instanceof Double) {
      double ii = (Double) noDataValue;
      for (int x = 0; x < grid.getXCells(); x++) {
        for (int y = 0; y < grid.getYCells(); y++) {
          raster.setSample(x, y, 0, ii);
        }
      }
    }

    return rasterFactory.create(name, raster, checkEnvelope(grid.getEnvelope()));
  }

  /**
   * Make an initialized raster image to write on, return it so that {@link #makeCoverage(String,
   * Grid, int, Object)} can later be called.
   */
  public static WritableRaster makeRaster(Geometry geometry, int type, Object noDataValue) {
    var shape = geometry.dimension(Geometry.Dimension.Type.SPACE).getShape();
    int width = Math.toIntExact(shape.get(0));
    int height = Math.toIntExact(shape.get(1));
    var raster = RasterFactory.createBandedRaster(type, width, height, 1, null);
    if (noDataValue instanceof Number missing) {
      double[] row = new double[width];
      java.util.Arrays.fill(row, missing.doubleValue());
      for (int y = 0; y < height; y++) raster.setSamples(0, y, width, 1, 0, row);
    }
    return raster;
  }

  /**
   * Make a coverage from a previously created raster.
   *
   * @param name
   * @param raster
   * @param geometry
   * @return
   */
  public static GridCoverage2D makeCoverage(String name, WritableRaster raster, Geometry geometry) {
    var scale = GeometryRepository.INSTANCE.scale(geometry);
    var jtsEnvelope = checkEnvelope(scale.getSpace().getEnvelope());
    return rasterFactory.create(name, raster, jtsEnvelope);
  }

  /**
   * Turn a state into a grid coverage. Assumes the state is scaled so that all the values will be
   * spatial.
   *
   * @return a Geotools grid coverage
   * @throws IllegalArgumentException if the state is not suitable for a raster representation.
   */
  public static GridCoverage2D stateToCoverage(
      Observation state,
      Storage.Scanner scanner,
      int type,
      Float noDataValue,
      boolean addKey,
      ContextScope scope,
      Function<Object, Object> transformation) {

    if (addKey) throw new KlabUnimplementedException("grid rendering with data key unported");
    var geometry = partitionGeometry(scanner);
    var raster = makeRaster(geometry, type, noDataValue);
    var xy = new long[2];
    while (scanner.hasNext()) {
      scanner.spatialCoordinates(xy);
      boolean valid = scanner.isValid();
      Object value = fetch(scanner);
      if (!valid || value == null) continue;
      if (transformation != null) value = transformation.apply(value);
      if (value == null) continue;
      double sample;
      if (scanner instanceof Storage.KeyScanner<?> keyed) sample = keyed.key().reverseLookup(value);
      else if (value instanceof Number number) sample = number.doubleValue();
      else if (value instanceof Boolean flag) sample = flag ? 1 : 0;
      else throw new IllegalArgumentException("Unsupported raster value " + value);
      raster.setSample(Math.toIntExact(xy[0]), raster.getHeight() - 1 - Math.toIntExact(xy[1]), 0, sample);
    }
    return makeCoverage(state.getObservable().getName(), raster, geometry);
  }

  private static Geometry partitionGeometry(Storage.Scanner scanner) {
    try {
      return GeometryRepository.INSTANCE.get(scanner.view().partition().geometry(), Geometry.class);
    } catch (UnsupportedOperationException legacy) {
      return scanner.shard().getGeometry();
    }
  }

  private static Object fetch(Storage.Scanner scanner) {
    return switch (scanner) {
      case Storage.DoubleScanner dScanner -> dScanner.get();
      case Storage.IntScanner iScanner -> iScanner.get();
      case Storage.BooleanScanner bScanner -> bScanner.get();
      case Storage.FloatScanner fScanner -> fScanner.get();
      case Storage.LongScanner lScanner -> lScanner.get();
      case Storage.KeyScanner<?> kScanner -> kScanner.get();
      default -> throw new IllegalArgumentException("Unsupported raster scanner " + scanner.getClass());
    };
  }

  //
  //  public static GridCoverage2D stateToIntCoverage(
  //      Observation state,
  //      Scheduler.Event locator,
  //      Integer noDataValue,
  //      Function<Object, Object> transformation) {
  //
  //    var grid =
  //
  // GeometryRepository.INSTANCE.scale(state.getGeometry()).getSpace().as(Tile.class).getGrid();
  //      var shape =
  //              GeometryRepository.INSTANCE.scale(state.getGeometry()).getSpace().as(Shape.class);
  //
  //    WritableRaster raster =
  //        createWritableRaster(
  //            (int) grid.getXCells(), (int) grid.getYCells(), Integer.class, null, noDataValue);
  //
  //    /*
  //     * only go through active cells. State should have been located through a proxy for other
  //     * extents.
  //     */
  //    for (ILocator position : locator) {
  //      Cell cell = position.as(Cell.class);
  //      Object o = state.get(position);
  //      if (o == null || (o instanceof Double && Double.isNaN((Double) o))) {
  //        raster.setSample((int) cell.getX(), (int) cell.getY(), 0, noDataValue);
  //      } else if (o instanceof Number) {
  //        if (transformation != null) {
  //          o = transformation.apply(o);
  //        }
  //        raster.setSample((int) cell.getX(), (int) cell.getY(), 0, ((Number) o).intValue());
  //      } else if (o instanceof Boolean) {
  //        if (transformation != null) {
  //          o = transformation.apply(o);
  //        }
  //        raster.setSample((int) cell.getX(), (int) cell.getY(), 0, (((Boolean) o) ? 1 : 0));
  //      } else if (o instanceof Concept) {
  //        if (transformation != null) {
  //          o = transformation.apply(o);
  //        }
  //        int value = state.getDataKey().reverseLookup((IConcept) o);
  //        raster.setSample((int) cell.getX(), (int) cell.getY(), 0, value);
  //      }
  //    }
  //
  //    ReferencedEnvelope jtsEnvelope = checkEnvelope(((.getShape().getJTSEnvelope());
  //
  //    return rasterFactory.create(state.getObservable().getName(), raster, jtsEnvelope);
  //  }

  public static ReferencedEnvelope checkEnvelope(Envelope envelope) {
    if (envelope instanceof EnvelopeImpl envImpl) {
      var env = envImpl.getJTSEnvelope();
      var crs = env.getCoordinateReferenceSystem();
      crs = checkCrs(crs);
      env = new ReferencedEnvelope(env, crs);
      return env;
    }
    throw new KlabIllegalArgumentException(
        "Envelope is not an instance of EnvelopeImpl: "
            + (envelope == null ? "NULL" : envelope.getClass().getName()));
  }

  public static CoordinateReferenceSystem checkCrs(CoordinateReferenceSystem crs) {
    // looking for EPSG code
    final var identifiers = crs.getIdentifiers();
    final var it = identifiers.iterator();
    String code = "";
    while (it.hasNext()) {
      final var identifier = it.next();
      final var cite = identifier.getAuthority();
      if (Citations.identifierMatches(cite, "EPSG")) {
        code = identifier.getCode();
        break;
      }
    }
    boolean useOriginal = !code.equals("");
    try {
      Integer.parseInt(code);
    } catch (Exception e) {
      useOriginal = false;
    }

    if (!useOriginal) {
      // Is there a good way to find a fix? For now let's guess based on encountered cases.

      // try to rebuild it
      try {
        Integer epsg = CRS.lookupEpsgCode(crs, false);
        if (epsg == null) {
          epsg = CRS.lookupEpsgCode(crs, true);
        }
        if (epsg != null) {
          code = "EPSG:" + epsg;
          crs = CRS.decode(code, true);
        }
      } catch (Exception e) {
        e.printStackTrace();
      }
    }
    return crs;
  }

  public static void coverageToState(
      GridCoverage2D layer, Observation state, Storage.Scanner scanner) {
    coverageToState(state, layer, scanner, null, null);
  }

  public static void coverageToState(
      Observation observation,
      GridCoverage2D layer,
      Storage.Scanner scanner,
      Function<Double, Double> transformation,
      ContextScope scope) {
    coverageToState(observation, layer, scanner, transformation, null, scope);
  }

  /**
   * Dump the data from a coverage into a pre-existing state. Use a DoubleScanner, which will wrap
   * the original if needed.
   */
  public static void coverageToState(
      Observation observation,
      GridCoverage2D layer,
      Storage.Scanner scanner,
      Function<Double, Double> transformation,
      Function<long[], Boolean> coordinateChecker,
      ContextScope scope) {

    var geometry = partitionGeometry(scanner);
    var xy = new long[2];
    try (var samples = new RasterSamples(layer, geometry, 0, null, null)) {
      while (scanner.hasNext()) {
        scanner.spatialCoordinates(xy);
        double value = coordinateChecker == null || coordinateChecker.apply(xy)
            ? samples.value(xy[0], xy[1]) : Double.NaN;
        if (transformation != null && !Double.isNaN(value)) value = transformation.apply(value);
        addValue(scanner, value);
      }
    }
  }

  private static void addValue(Storage.Scanner scanner, double value) {
    switch (scanner) {
      case Storage.DoubleScanner s -> s.add(value);
      case Storage.FloatScanner s -> s.add((float) value);
      case Storage.IntScanner s -> s.add(Double.isNaN(value) ? Integer.MIN_VALUE : (int) value);
      case Storage.LongScanner s -> s.add(Double.isNaN(value) ? Long.MIN_VALUE : (long) value);
      case Storage.BooleanScanner s -> s.add(!Double.isNaN(value) && value != 0);
      case Storage.KeyScanner s -> s.add(Double.isNaN(value) ? null : (java.io.Serializable) s.key().lookup((int) value));
      default -> throw new IllegalArgumentException("Unsupported raster scanner " + scanner.getClass());
    }
  }

  //  /**
  //   * FIXME remove - snippet for later
  //   *
  //   * <p>Creates a {@link WritableRaster writable raster}.
  //   *
  //   * @param width width of the raster to create.
  //   * @param height height of the raster to create.
  //   * @param dataClass data type for the raster. If <code>null</code>, defaults to double.
  //   * @param sampleModel the samplemodel to use. If <code>null</code>, defaults to <code>
  //   *     new ComponentSampleModel(dataType, width, height, 1, width, new int[]{0});</code>.
  //   * @param value value to which to set the raster to. If null, the default of the raster
  // creation
  //   *     is used, which is 0.
  //   * @return a {@link WritableRaster writable raster}.
  //   */
  //  public static WritableRaster createWritableRaster(
  //      int width, int height, Class<?> dataClass, SampleModel sampleModel, Object value) {
  //    int dataType = DataBuffer.TYPE_DOUBLE;
  //    if (dataClass != null) {
  //      if (dataClass.isAssignableFrom(Integer.class)) {
  //        dataType = DataBuffer.TYPE_INT;
  //      } else if (dataClass.isAssignableFrom(Float.class)) {
  //        dataType = DataBuffer.TYPE_FLOAT;
  //      } else if (dataClass.isAssignableFrom(Byte.class)) {
  //        dataType = DataBuffer.TYPE_BYTE;
  //      } else if (dataClass.isAssignableFrom(Short.class)) {
  //        dataType = DataBuffer.TYPE_SHORT;
  //      }
  //    }
  //
  //    if (sampleModel == null) {
  //      sampleModel = new ComponentSampleModel(dataType, width, height, 1, width, new int[] {0});
  //    }
  //
  //    WritableRaster raster = RasterFactory.createWritableRaster(sampleModel, null);
  //    if (value != null) {
  //      // autobox only once
  //      if (value instanceof Double) {
  //        Double valueObj = (Double) value;
  //        double v = valueObj;
  //        double[] dArray = new double[sampleModel.getNumBands()];
  //        for (int i = 0; i < dArray.length; i++) {
  //          dArray[i] = v;
  //        }
  //        for (int y = 0; y < height; y++) {
  //          for (int x = 0; x < width; x++) {
  //            raster.setPixel(x, y, dArray);
  //          }
  //        }
  //      } else if (value instanceof Integer) {
  //        Integer valueObj = (Integer) value;
  //        int v = valueObj;
  //        int[] dArray = new int[sampleModel.getNumBands()];
  //        for (int i = 0; i < dArray.length; i++) {
  //          dArray[i] = v;
  //        }
  //        for (int y = 0; y < height; y++) {
  //          for (int x = 0; x < width; x++) {
  //            raster.setPixel(x, y, dArray);
  //          }
  //        }
  //      } else if (value instanceof Float) {
  //        Float valueObj = (Float) value;
  //        float v = valueObj;
  //        float[] dArray = new float[sampleModel.getNumBands()];
  //        for (int i = 0; i < dArray.length; i++) {
  //          dArray[i] = v;
  //        }
  //        for (int y = 0; y < height; y++) {
  //          for (int x = 0; x < width; x++) {
  //            raster.setPixel(x, y, dArray);
  //          }
  //        }
  //      } else {
  //        double v = ((Number) value).doubleValue();
  //        double[] dArray = new double[sampleModel.getNumBands()];
  //        for (int i = 0; i < dArray.length; i++) {
  //          dArray[i] = v;
  //        }
  //        for (int y = 0; y < height; y++) {
  //          for (int x = 0; x < width; x++) {
  //            raster.setPixel(x, y, dArray);
  //          }
  //        }
  //      }
  //    }
  //    return raster;
  //  }
  //
  //  /**
  //   * FIXME remove - snippet for later
  //   *
  //   * @param file
  //   */
  //  public static void createBigTiff(File file) {
  //
  //    /*
  //     * I first decide if tiling must be used and which size must be used (borrowed from
  //     * ArcGridsImageReader), then I create the image, then I fill all the image with some
  //     * useless values, and finally try to create a coverage and write this to disk by using
  //     * GeoTiffWriter.
  //     */
  //
  //    /** Minimum size of a certain file source that neds tiling. */
  //    final int MIN_SIZE_NEED_TILING = 5242880; // 5 MByte
  //    /** Defaul tile size. */
  //    final int DEFAULT_TILE_SIZE = 1048576 / 2; // 1 MByte
  //
  //    // if the imageSize is bigger than MIN_SIZE_NEED_TILING
  //    // we proceed to image tiling
  //    boolean isTiled = false;
  //
  //    /** Tile width for the underlying raster. */
  //    int tileWidth = -1;
  //
  //    /** Tile height for the underlying raster. */
  //    int tileHeight = -1;
  //
  //    /** Image Size */
  //    long imageSize = -1;
  //
  //    try {
  //      CoordinateReferenceSystem crs = CRS.decode("EPSG:3035");
  //      int width = 30000, height = 28000;
  //      int sampleSizeByte = DataBuffer.getDataTypeSize(DataBuffer.TYPE_FLOAT);
  //      imageSize = (long) width * (long) height * (long) sampleSizeByte;
  //
  //      /** Setting Tile Dimensions (If Tiling is supported) */
  //      // if the Image Size is greater than a certain dimension
  //      // (MIN_SIZE_NEED_TILING), the image needs to be tiled
  //      if (imageSize >= MIN_SIZE_NEED_TILING) {
  //        isTiled = true;
  //
  //        // This implementation supposes that tileWidth is
  //        // equal to the width
  //        // of the whole image
  //        tileWidth = width;
  //
  //        // actually (need improvements) tileHeight is given by
  //        // the default tile size divided by the tileWidth
  //        // multiplied by the
  //        // sample size (in byte)
  //        tileHeight = DEFAULT_TILE_SIZE / (tileWidth * sampleSizeByte);
  //
  //        // if computed tileHeight is zero, it is setted to 1
  //        // as precaution
  //        if (tileHeight < 1) {
  //          tileHeight = 1;
  //        }
  //
  //      } else {
  //        // If no Tiling needed, I set the tile sizes equal to the image
  //        // sizes
  //        tileWidth = width;
  //        tileHeight = height;
  //      }
  //
  //      ReferencedEnvelope envelope = new ReferencedEnvelope(crs, 0, 0, width, height);
  //      SampleModel sampleModel =
  //          new ComponentSampleModel(
  //              DataBuffer.TYPE_FLOAT, tileWidth, tileHeight, 1, tileWidth, new int[] {0});
  //      DiskMemImage img = new DiskMemImage(width, height, sampleModel);
  //
  //      WritableRectIter iter = RectIterFactory.createWritable(img, null);
  //      do {
  //        int x = 0;
  //        do {
  //          iter.setSample(x / tileWidth);
  //        } while (!iter.nextPixelDone());
  //      } while (!iter.nextLineDone());
  //
  //      GridCoverageFactory factory = CoverageFactoryFinder.getGridCoverageFactory(null);
  //
  //      GridCoverage2D gc = factory.create("bigtif", img, envelope);
  //
  //      GeoTiffFormat fmt = new GeoTiffFormat();
  //      // getting the write parameters
  //      final GeoTiffWriteParams wp = new GeoTiffWriteParams();
  //
  //      // setting compression to Deflate
  //      wp.setCompressionMode(GeoTiffWriteParams.MODE_EXPLICIT);
  //      wp.setCompressionType("Deflate");
  //      wp.setCompressionQuality(0.75F);
  //
  //      // setting the tile size to 256X256
  //      wp.setTilingMode(GeoToolsWriteParams.MODE_EXPLICIT);
  //      wp.setTiling(256, 256);
  //
  //      // setting the write parameters for this geotiff
  //      final ParameterValueGroup[] params = {fmt.getWriteParameters()};
  //
  //      params[0]
  //          .parameter(AbstractGridFormat.GEOTOOLS_WRITE_PARAMS.getName().toString())
  //          .setValue(wp);
  //
  //      AbstractGridCoverageWriter writer = new GeoTiffWriter(file);
  //      writer.write(gc /* .view(ViewType.GEOPHYSICS) */, params);
  //
  //    } catch (Exception e) {
  //      e.printStackTrace();
  //    }
  //  }
  ////
  ////  /**
  ////   * Dump one or more states to rasters in the klab configuration folder.
  ////   *
  ////   * <p>This is executed only if the {@link
  // IConfigurationService#KLAB_MODEL_DUMP_INTERMEDIATE} is
  ////   * set to true. So no need to create a check in the model.
  ////   *
  ////   * <p>The folder used is currently hardcoded to "intermediate_data_dump_folder". Subfolders
  // based
  ////   * on the timestamp of the context time step are generated.
  ////   *
  ////   * @param scope the context to use.
  ////   * @param producingModel the model that produces the raster
  ////   * @param states a list of states that are to be dumped to raster.
  ////   */
  ////  public void dumpToRaster(IContextualizationScope scope, String producingModel, IState...
  // states) {
  ////    String dumpIntermediate =
  ////        Configuration.INSTANCE.getProperty(
  ////            IConfigurationService.KLAB_MODEL_DUMP_INTERMEDIATE, "false");
  ////    boolean doDump = Boolean.parseBoolean(dumpIntermediate);
  ////    if (!doDump) {
  ////      return;
  ////    }
  ////
  ////    File klabFolder = Configuration.INSTANCE.getDataPath();
  ////
  ////    File dumpFolder = new File(klabFolder, "intermediate_data_dump_folder");
  ////    if (!dumpFolder.exists()) {
  ////      dumpFolder.mkdirs();
  ////    }
  ////
  ////    long ts = scope.getScale().getTime().getStart().getMilliseconds();
  ////    SimpleDateFormat f = new SimpleDateFormat("yyyyMMdd_HHmmss");
  ////
  ////    // TODO check if it makes sense to also add context subject, it seems to make it less
  ////    // readable.
  ////    // String contextName = "";
  ////    // if (!scope.getRootSubject().equals(scope.getContextSubject())) {
  ////    // contextName = scope.getContextSubject().getName() + "_";
  ////    // }
  ////
  ////    for (IState state : states) {
  ////      if (state != null) {
  ////        GridCoverage2D coverage =
  ////            GeotoolsUtils.INSTANCE.stateToCoverage(state, scope.getScale(), false);
  ////        // String name = contextName + state.getObservable().getName();
  ////        String name = state.getObservable().getName();
  ////
  ////        String dateStr = f.format(new Date(ts));
  ////        String fileName = producingModel + "-model__" + name + "-obs.tiff";
  ////
  ////        File outFolder = new File(dumpFolder, dateStr);
  ////        if (!outFolder.exists()) {
  ////          outFolder.mkdir();
  ////        }
  ////        File outfile = new File(outFolder, fileName);
  ////
  ////        scope.getMonitor().debug("Dumping state of ts " + dateStr + " to file " + fileName);
  ////
  ////        try {
  ////          final GeoTiffFormat format = new GeoTiffFormat();
  ////          final GeoTiffWriteParams wp = new GeoTiffWriteParams();
  ////          wp.setCompressionMode(GeoTiffWriteParams.MODE_DEFAULT);
  ////          wp.setTilingMode(GeoToolsWriteParams.MODE_DEFAULT);
  ////          final ParameterValueGroup paramWrite = format.getWriteParameters();
  ////          paramWrite
  ////              .parameter(AbstractGridFormat.GEOTOOLS_WRITE_PARAMS.getName().toString())
  ////              .setValue(wp);
  ////          GeoTiffWriter gtw =
  ////              new GeoTiffWriter(
  ////                  outfile, new Hints(Hints.FORCE_LONGITUDE_FIRST_AXIS_ORDER, Boolean.TRUE));
  ////          gtw.write(
  ////              coverage,
  ////              (GeneralParameterValue[]) paramWrite.values().toArray(new
  // GeneralParameterValue[1]));
  ////        } catch (Exception e) {
  ////          e.printStackTrace();
  ////          scope.getMonitor().error(e.getMessage());
  ////        }
  ////      }
  ////    }
  ////  }
  ////
  ////  /**
  ////   * Dump one or more coverages to a raster in the klab configuration folder. This is called
  // only
  ////   * for special purposes so it disregards the {@link
  ////   * IConfigurationService#KLAB_MODEL_DUMP_INTERMEDIATE} setting and just dumps the file when
  ////   * called.
  ////   *
  ////   * <p>The folder used is currently hardcoded to "intermediate_data_dump_folder_raw".
  // Subfolders
  ////   * based on the timestamp of the context time step are generated.
  ////   *
  ////   * @param scope the context to use.
  ////   * @param producingModel the model that produces the raster
  ////   * @param states a list of states that are to be dumped to raster.
  ////   */
  ////  public void dumpToRaster(
  ////      IContextualizationScope scope, String producingModel, GridCoverage2D... states) {
  ////    // String dumpIntermediate = Configuration.INSTANCE
  ////    // .getProperty(IConfigurationService.KLAB_MODEL_DUMP_INTERMEDIATE, "false");
  ////    // boolean doDump = Boolean.parseBoolean(dumpIntermediate);
  ////    // if (/* ! */doDump) {
  ////    // return;
  ////    // }
  ////
  ////    File klabFolder = Configuration.INSTANCE.getDataPath();
  ////
  ////    File dumpFolder = new File(klabFolder, "intermediate_data_dump_folder_raw");
  ////    if (!dumpFolder.exists()) {
  ////      dumpFolder.mkdirs();
  ////    }
  ////
  ////    long ts = scope.getScale().getTime().getStart().getMilliseconds();
  ////    SimpleDateFormat f = new SimpleDateFormat("yyyyMMdd_HHmmss");
  ////
  ////    // TODO check if it makes sense to also add context subject, it seems to make it less
  ////    // readable.
  ////    // String contextName = "";
  ////    // if (!scope.getRootSubject().equals(scope.getContextSubject())) {
  ////    // contextName = scope.getContextSubject().getName() + "_";
  ////    // }
  ////
  ////    for (GridCoverage2D coverage : states) {
  ////
  ////      // String name = contextName + state.getObservable().getName();
  ////      String name = coverage.getName().toString();
  ////
  ////      String dateStr = f.format(new Date(ts));
  ////      String fileName = producingModel + "-model__" + name + "-obs.tiff";
  ////
  ////      File outFolder = new File(dumpFolder, dateStr);
  ////      if (!outFolder.exists()) {
  ////        outFolder.mkdir();
  ////      }
  ////      File outfile = new File(outFolder, fileName);
  ////
  ////      scope.getMonitor().debug("Dumping state of ts " + dateStr + " to file " + fileName);
  ////
  ////      try {
  ////        final GeoTiffFormat format = new GeoTiffFormat();
  ////        final GeoTiffWriteParams wp = new GeoTiffWriteParams();
  ////        wp.setCompressionMode(GeoTiffWriteParams.MODE_DEFAULT);
  ////        wp.setTilingMode(GeoToolsWriteParams.MODE_DEFAULT);
  ////        final ParameterValueGroup paramWrite = format.getWriteParameters();
  ////        paramWrite
  ////            .parameter(AbstractGridFormat.GEOTOOLS_WRITE_PARAMS.getName().toString())
  ////            .setValue(wp);
  ////        GeoTiffWriter gtw =
  ////            new GeoTiffWriter(
  ////                outfile, new Hints(Hints.FORCE_LONGITUDE_FIRST_AXIS_ORDER, Boolean.TRUE));
  ////        gtw.write(
  ////            coverage,
  ////            (GeneralParameterValue[]) paramWrite.values().toArray(new
  // GeneralParameterValue[1]));
  ////      } catch (Exception e) {
  ////        e.printStackTrace();
  ////        scope.getMonitor().error(e.getMessage());
  ////      }
  ////    }
  ////  }
  ////
  ////  public void dumpFailingOperationGeometries(
  ////      String operationName, org.locationtech.jts.geom.Geometry... geometries) {
  ////    String dumpIntermediate =
  ////        Configuration.INSTANCE.getProperty(
  ////            IConfigurationService.KLAB_MODEL_DUMP_INTERMEDIATE, "false");
  ////    boolean doDump = Boolean.parseBoolean(dumpIntermediate);
  ////    if (doDump) {
  ////      File klabFolder = Configuration.INSTANCE.getDataPath();
  ////      File dumpFolder = new File(klabFolder, "failing_operations_geometries");
  ////      if (!dumpFolder.exists()) {
  ////        dumpFolder.mkdirs();
  ////      }
  ////
  ////      SimpleDateFormat f = new SimpleDateFormat("yyyyMMdd_HHmmss_SSS");
  ////      String dateStr = f.format(new Date());
  ////      String fileName = dateStr + "_" + operationName + ".csv";
  ////
  ////      File outFolder = new File(dumpFolder, dateStr);
  ////      if (!outFolder.exists()) {
  ////        outFolder.mkdir();
  ////      }
  ////      File outfile = new File(outFolder, fileName);
  ////      StringBuilder sb = new StringBuilder("wkt;\n");
  ////      for (org.locationtech.jts.geom.Geometry geometry : geometries) {
  ////        sb.append(geometry.toText()).append(";\n");
  ////      }
  ////      try {
  ////        FileUtilities.writeFile(sb.toString(), outfile);
  ////      } catch (IOException e) {
  ////        e.printStackTrace();
  ////      }
  ////    }
  ////  }
  ////
  ////  boolean hasData(GridCoverage2D tiff) {
  ////
  ////    RenderedImage image = tiff.getRenderedImage();
  ////    RandomIter iterator = RandomIterFactory.create(image, null);
  ////
  ////    for (int i = 0; i < tiff.getNumSampleDimensions(); i++) {
  ////      for (int x = tiff.getGridGeometry().getGridRange().getLow(0);
  ////          x <= tiff.getGridGeometry().getGridRange().getHigh(0);
  ////          x++) {
  ////        for (int y = tiff.getGridGeometry().getGridRange().getLow(1);
  ////            y <= tiff.getGridGeometry().getGridRange().getHigh(1);
  ////            y++) {
  ////          Double value = iterator.getSampleDouble(x, y, i);
  ////          if (!Double.isNaN(value)) {
  ////            return true;
  ////          }
  ////        }
  ////      }
  ////    }
  ////    return false;
  ////  }
  //// }
  //
  // class BigCoverage {
  //
  //  private static final int IMAGE_WIDTH = 10000;
  //  private static final int IMAGE_HEIGHT = 10000;
  //
  //  public static void main(String[] args) throws Exception {
  //
  //    /*
  //     * TODO this works - use for larger TIFFs instead of current
  //     */
  //
  //    JFileDataStoreChooser chooser = new JFileDataStoreChooser("tif");
  //    chooser.setDialogTitle("Create GeoTiff file");
  //
  //    File file = null;
  //    if (chooser.showSaveDialog(null) == JFileDataStoreChooser.APPROVE_OPTION) {
  //      file = chooser.getSelectedFile();
  //    }
  //
  //    if (file == null) {
  //      return;
  //    }
  //
  //    ParameterBlockImageN pb = new ParameterBlockImageN("Constant");
  //    pb.setParameter("width", (float) IMAGE_WIDTH);
  //    pb.setParameter("height", (float) IMAGE_HEIGHT);
  //    pb.setParameter("bandValues", new Double[] {0.0d});
  //
  //    final int tileWidth = 512;
  //
  //    ImageLayout layout = new ImageLayout();
  //    layout.setTileWidth(tileWidth);
  //    layout.setTileHeight(tileWidth);
  //
  //    RenderingHints hints = new RenderingHints(ImageN.KEY_IMAGE_LAYOUT, layout);
  //
  //    RenderedOp image = ImageN.create("Constant", pb, hints);
  //
  //    GeoTiffWriter writer = new GeoTiffWriter(file, null);
  //    GridCoverageFactory factory = new GridCoverageFactory();
  //    ReferencedEnvelope env =
  //        new ReferencedEnvelope(
  //                new Rectangle(0, 0, IMAGE_WIDTH, IMAGE_HEIGHT),
  //                ((ProjectionImpl)Projection.getLatLon()).getCoordinateReferenceSystem());
  //    GridCoverage2D coverage = factory.create("coverage", image, env);
  //    writer.write(coverage, null);
  //  }
}
