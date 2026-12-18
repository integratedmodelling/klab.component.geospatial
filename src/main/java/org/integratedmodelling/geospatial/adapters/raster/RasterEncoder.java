/*
 * This file is part of k.LAB.
 *
 * k.LAB is free software: you can redistribute it and/or modify it under the terms of the Affero
 * GNU General Public License as published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * A copy of the GNU Affero General Public License is distributed in the root directory of the k.LAB
 * distribution (LICENSE.txt). If this cannot be found see <http://www.gnu.org/licenses/>.
 *
 * Copyright (C) 2007-2018 integratedmodelling.org and any authors mentioned in author tags. All
 * rights reserved.
 */
package org.integratedmodelling.geospatial.adapters.raster;

import groovy.lang.GroovyShell;
import groovy.lang.Script;
import org.integratedmodelling.geospatial.utils.RasterSamples;
import java.io.File;
import java.io.IOException;
import java.util.*;

import org.eclipse.imagen.*;
import org.geotools.api.coverage.grid.GridCoverage;
import org.geotools.api.referencing.crs.CoordinateReferenceSystem;
import org.geotools.coverage.grid.GeneralGridEnvelope;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridGeometry2D;
import org.geotools.coverage.grid.io.AbstractGridFormat;
import org.geotools.coverage.grid.io.GridCoverage2DReader;
import org.geotools.coverage.grid.io.GridFormatFinder;
import org.geotools.coverage.processing.Operations;
import org.geotools.gce.geotiff.GeoTiffFormat;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.util.factory.Hints;
import org.integratedmodelling.geospatial.adapters.RasterAdapter;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.configuration.Configuration;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.exceptions.KlabIOException;
import org.integratedmodelling.klab.api.exceptions.KlabInternalErrorException;
import org.integratedmodelling.klab.api.exceptions.KlabResourceAccessException;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.common.data.ExportFileCache;
import org.integratedmodelling.klab.runtime.scale.space.EnvelopeImpl;
import org.integratedmodelling.klab.runtime.scale.space.ProjectionImpl;
import org.integratedmodelling.klab.utilities.Utils;


/**
 * The {@code RasterEncoder} adapts a raster resource (file-based) to a passed geometry and builds
 * the correspondent Data buffer.
 */
public enum RasterEncoder {
  INSTANCE;

  // TODO substitute these with a more standardizable component option API
  private static final String OPTION_DO_NOT_CREATE_INDIVIDUAL_FOLDERS = "raster.individual.folders";
  private static final String OPTION_DO_NOT_ZIP_MULTIPLE_FILES =
      "raster.do.not.zip individual.files";
  private ExportFileCache cache;

  public ExportFileCache getCache() {
    if (cache == null) {
      cache =
          new ExportFileCache(
              Configuration.INSTANCE.getDataPath("klab.component.geospatial/cache"),
              "raster.cache",
              /* TODO configure */ 1024);
    }
    return cache;
  }

  /**
   * Sample at the coordinates of the supplied writable partition, in its traversal order.
   */
  public void encodeFromCoverage(
      Resource resource,
      Parameters<String> urnParameters,
      GridCoverage coverage,
      Geometry geometry,
      Storage.DoubleScanner filler,
      ContextScope scope) {

    encodeFromCoverage(resource, urnParameters, coverage, geometry, filler, scope, null);
  }

  public void encodeFromCoverage(Resource resource, Parameters<String> urnParameters, GridCoverage coverage,
      Geometry geometry, Storage.DoubleScanner filler, ContextScope scope,
      java.util.function.IntFunction<double[]> advertisedNoData) {
    var options = parameters(resource, urnParameters);
    var transform = transformation(options);
    try (var samples = samples(coverage, geometry, options, advertisedNoData)) {
      var coordinates = new long[2];
      while (filler.hasNext()) {
        filler.spatialCoordinates(coordinates);
        filler.add(apply(transform, samples.value(coordinates[0], coordinates[1])));
      }
    }
  }

  /** One target partition accumulates chronologically ordered assets; missing values never cover valid samples. */
  public static final class Mosaic {
    public enum Aggregation { SUBSTITUTE, SUM, AVG, MOST_POPULAR_VALUE }

    private final Geometry geometry;
    private final int width, height;
    private final double[] values;
    private final Aggregation aggregation;
    private final int[] counts;
    private final java.util.Map<Integer, java.util.Map<Double, Integer>> histograms = new java.util.HashMap<>();
    private final int histogramLimit = Integer.getInteger("klab.stac.maxHistogramEntries", 1_000_000);
    private int histogramEntries;

    public Mosaic(Geometry geometry) {
      this(geometry, Aggregation.SUBSTITUTE);
    }

    public Mosaic(Geometry geometry, Aggregation aggregation) {
      this.geometry = geometry;
      this.aggregation = aggregation;
      var shape = geometry.dimension(Geometry.Dimension.Type.SPACE).getShape();
      width = Math.toIntExact(shape.get(0));
      height = Math.toIntExact(shape.get(1));
      long cells = Math.multiplyExact((long) width, height);
      if (cells > Long.getLong("klab.hm.maxRasterCells", 16L * 1024 * 1024))
        throw new IllegalArgumentException("STAC mosaic exceeds the target partition cell budget");
      values = new double[Math.toIntExact(cells)];
      Arrays.fill(values, Double.NaN);
      counts = aggregation == Aggregation.AVG || aggregation == Aggregation.MOST_POPULAR_VALUE
          ? new int[values.length] : null;
    }

    public void add(GridCoverage source, Resource resource, Parameters<String> overrides,
        java.util.function.IntFunction<double[]> advertisedNoData) {
      var options = parameters(resource, overrides);
      try (var samples = INSTANCE.samples(source, geometry, options, advertisedNoData)) {
        for (int y = 0; y < height; y++) {
          for (int x = 0; x < width; x++) {
            double sample = samples.value(x, y);
            if (!Double.isNaN(sample)) accumulate(y * width + x, sample);
          }
        }
      }
    }

    private void accumulate(int cell, double sample) {
      switch (aggregation) {
        case SUBSTITUTE -> values[cell] = sample;
        case SUM -> values[cell] = Double.isNaN(values[cell]) ? sample : values[cell] + sample;
        case AVG -> {
          int count = ++counts[cell];
          values[cell] = count == 1 ? sample : values[cell] * ((count - 1.0) / count) + sample / count;
        }
        case MOST_POPULAR_VALUE -> mode(cell, sample == 0 ? 0 : sample);
      }
    }

    private void mode(int cell, double sample) {
      var histogram = histograms.get(cell);
      if (histogram == null) {
        if (counts[cell] == 0 || values[cell] == sample) {
          values[cell] = sample;
          counts[cell]++;
          return;
        }
        reserveHistogramEntries(2);
        histogram = new java.util.HashMap<>();
        histogram.put(values[cell], counts[cell]);
        histogram.put(sample, 0);
        histograms.put(cell, histogram);
      } else if (!histogram.containsKey(sample)) {
        reserveHistogramEntries(1);
      }
      int count = histogram.merge(sample, 1, Integer::sum);
      // Items arrive in deterministic chronological order, so the latest occurrence breaks ties.
      if (count >= histogram.get(values[cell])) values[cell] = sample;
    }

    private void reserveHistogramEntries(int entries) {
      if (entries > histogramLimit - histogramEntries) {
        throw new IllegalArgumentException("STAC mode exceeds the histogram budget; use a smaller grid or time window");
      }
      histogramEntries += entries;
    }

    public void write(Resource resource, Parameters<String> overrides, Storage.DoubleScanner output) {
      write(resource, overrides, output, java.util.function.DoubleUnaryOperator.identity());
    }

    public void write(Resource resource, Parameters<String> overrides, Storage.DoubleScanner output,
        java.util.function.DoubleUnaryOperator select) {
      var transform = transformation(parameters(resource, overrides));
      var xy = new long[2];
      while (output.hasNext()) {
        output.spatialCoordinates(xy);
        var value = values[Math.toIntExact(xy[1] * width + xy[0])];
        output.add(apply(transform, select.applyAsDouble(value)));
      }
    }
  }

  private RasterSamples samples(GridCoverage source, Geometry geometry, Parameters<String> options,
      java.util.function.IntFunction<double[]> advertisedNoData) {
    String operation = options.get(RasterAdapter.BANDMIXER_PARAM, String.class);
    var mixer = operation == null ? null : BandMixing.Operation.valueOf(operation.trim().toUpperCase(Locale.ROOT));
    return new RasterSamples(source, geometry, options.get(RasterAdapter.BAND_PARAM, 0), mixer,
        options.get(RasterAdapter.NODATA_PARAM, Double.class), getInterpolation(options), advertisedNoData);
  }

  private static Script transformation(Parameters<String> options) {
    String expression = options.get(RasterAdapter.TRANSFORM_PARAM, String.class);
    return expression == null || expression.isBlank() ? null : new GroovyShell().parse(expression);
  }

  private static double apply(Script transform, double value) {
    if (transform == null || Double.isNaN(value)) return value;
    transform.setProperty("self", value);
    return transform.run() instanceof Number number ? number.doubleValue() : Double.NaN;
  }

  /** URN parameters take precedence, including when a legacy spelling uses different case. */
  public static Parameters<String> parameters(Resource resource, Parameters<String> overrides) {
    var values = new TreeMap<String, Object>(String.CASE_INSENSITIVE_ORDER);
    if (resource.getMetadata() != null && resource.getMetadata().containsKey(RasterAdapter.INTERPOLATION_PARAM)) {
      values.put(RasterAdapter.INTERPOLATION_PARAM, resource.getMetadata().get(RasterAdapter.INTERPOLATION_PARAM));
    }
    values.putAll(resource.getParameters());
    if (overrides != null) values.putAll(overrides);
    var result = Parameters.<String>create();
    for (String key : List.of(RasterAdapter.NODATA_PARAM, RasterAdapter.BAND_PARAM,
        RasterAdapter.BANDMIXER_PARAM, RasterAdapter.TRANSFORM_PARAM, RasterAdapter.INTERPOLATION_PARAM)) {
      if (values.containsKey(key)) result.put(key, values.get(key));
    }
    return result;
  }

  private CoordinateReferenceSystem getCrs(Geometry geometry) {
    var scale = Scale.create(geometry);
    var space = scale.getSpace();
    return ((ProjectionImpl) space.getProjection()).getCoordinateReferenceSystem();
  }

  private Interpolation getInterpolation(Parameters<String> options) {
    var method = options.get(RasterAdapter.INTERPOLATION_PARAM, "nearest");
    return Interpolation.getInstance(switch (RasterAdapter.Interpolation.fromField(method)) {
      case NEAREST_NEIGHBOR -> Interpolation.INTERP_NEAREST;
      case BILINEAR -> Interpolation.INTERP_BILINEAR;
      case BICUBIC -> Interpolation.INTERP_BICUBIC;
      case BICUBIC2 -> Interpolation.INTERP_BICUBIC_2;
    });
  }

  private ReferencedEnvelope getEnvelope(Geometry geometry, CoordinateReferenceSystem crs) {
    var scale = Scale.create(geometry);
    var space = scale.getSpace();
    return ((EnvelopeImpl) space.getEnvelope()).getJTSEnvelope();
  }

  private GridGeometry2D getGridGeometry(Geometry geometry, ReferencedEnvelope envelope) {

    var space = geometry.dimension(Geometry.Dimension.Type.SPACE);
    if (space.getDimensionality() != 2 || !space.isRegular()) {
      throw new KlabInternalErrorException(
          "raster encoder: cannot create grid for raster projection: shape is not a grid");
    }
    GeneralGridEnvelope gridRange =
        new GeneralGridEnvelope(
            new int[] {0, 0},
            new int[] {space.getShape().get(0).intValue(), (space.getShape().get(1).intValue())},
            false);

    return new GridGeometry2D(gridRange, envelope);
  }

  /** Return a coverage resampled to the requested geometry for callers that require an image. */
  public GridCoverage getCoverage(Resource resource, Geometry geometry) {
    var coverage = readCoverage(sourceFile(resource));
    var interpolation = getInterpolation(parameters(resource, null));
    CoordinateReferenceSystem crs = getCrs(geometry);
    ReferencedEnvelope envelope = getEnvelope(geometry, crs);
    GridGeometry2D gridGeometry = getGridGeometry(geometry, envelope);
    return (GridCoverage) Operations.DEFAULT.resample(coverage, crs, gridGeometry, interpolation);
  }

  public File sourceFile(Resource resource) {
    for (var file : resource.getLocalFiles()) {
      if (RasterAdapter.fileExtensions.contains(Utils.Files.getFileExtension(file).toLowerCase(Locale.ROOT))
          && file.isFile() && file.canRead()) return file;
    }

    throw new KlabResourceAccessException("Cannot read raster resource " + resource.getUrn());
  }

  public void encodeFile(Resource resource, Parameters<String> overrides, File file, Geometry geometry,
      Storage.DoubleScanner scanner, ContextScope scope) {
    withFileCoverage(file, coverage -> {
      encodeFromCoverage(resource, overrides, coverage, geometry, scanner, scope);
      return null;
    });
  }

  public <T> T withFileCoverage(File file, java.util.function.Function<GridCoverage2D, T> operation) {
    var reader = openReader(file);
    try (java.io.Closeable owner = reader::dispose) {
      var coverage = reader.read();
      try { return operation.apply(coverage); } finally { dispose(coverage); }
    } catch (IOException failure) {
      throw new KlabIOException(failure);
    }
  }

  public static void dispose(GridCoverage2D coverage) {
    try {
      if (coverage.getRenderedImage() instanceof PlanarImage image)
        org.geotools.image.util.ImageUtilities.disposePlanarImageChain(image);
    } finally { coverage.dispose(true); }
  }

  private GridCoverage2DReader openReader(File mainFile) {

    var extension = Utils.Files.getFileExtension(mainFile).toLowerCase(Locale.ROOT);
    AbstractGridFormat format = RasterAdapter.fileExtensions.contains(extension)
        ? new GeoTiffFormat() : GridFormatFinder.findFormat(mainFile);
    Hints hints = format instanceof GeoTiffFormat
        ? new Hints(Hints.FORCE_LONGITUDE_FIRST_AXIS_ORDER, Boolean.TRUE) : new Hints();
    GridCoverage2DReader reader = format.getReader(mainFile, hints);
    if (reader == null) throw new KlabIOException("No coverage reader for " + mainFile);
    return reader;
  }

  public GridCoverage readCoverage(File mainFile) {
    var reader = openReader(mainFile);
    try (java.io.Closeable owner = reader::dispose) {
      return reader.read();
    } catch (IOException e) {
      throw new KlabIOException(e);
    }
  }

  //  public boolean exportCoverage(
  //      Observation observation,
  //      Scheduler.Event locator,
  //      GridCoverage coverage,
  //      File file,
  //      Parameters<String> options,
  //      Scope scope) {
  //
  //    boolean addStyle = file.getName().endsWith(".zip");
  //    var format = Utils.Files.getFileExtension(file);
  //
  //    boolean samefolder = options.get(OPTION_DO_NOT_CREATE_INDIVIDUAL_FOLDERS, Boolean.FALSE);
  //
  //    //      if (observation instanceof IState
  //    //          && observation.getGeometry().getDimension(Type.SPACE) != null) {
  //    //
  //    //        if (observation.getScale().isSpatiallyDistributed()
  //    //            && observation.getScale().getSpace().isRegular()) {
  //    File dir = Utils.Files.changeExtension(file, "dir");
  //    File out = new File(dir, Utils.Files.getFileName(file));
  //    if (!samefolder) {
  //      dir.mkdirs();
  //    } else {
  //      dir.getAbsoluteFile().getParentFile().mkdirs();
  //      out = new File(dir.getAbsoluteFile().getParentFile(), Utils.Files.getFileName(file));
  //    }
  //    //          GridCoverage2D coverage;
  //    //          IState state = (IState) observation;
  //    var service =
  //        scope.getService(
  //            RuntimeService.class,
  //            s -> s.serviceId().equals(observation.getContextualizationData().getServiceId()));
  //    var dataKey = service.retrieveAsset(observation.getUrn(), locator, DataKey.class, scope);
  //    var colormap = service.retrieveAsset(observation.getUrn(), locator, Colormap.class, scope);
  //    File outQml = Utils.Files.changeExtension(out, "qml");
  //    if (dataKey != null) {
  //      File outAux = Utils.Files.changeExtension(out, "tiff.aux.xml");
  //      File outCpg = Utils.Files.changeExtension(out, "tiff.vat.cpg");
  //      File outDbf = Utils.Files.changeExtension(out, "tiff.vat.dbf");
  //      try {
  //        // write categories aux xml
  //        writeAuxXml(outAux, dataKey);
  //
  //        // write categories dbf
  //        writeAuxDbf(outDbf, dataKey);
  //        FileUtils.writeStringToFile(outCpg, "UTF-8");
  //
  //        // write QGIS style
  //        writeQgisStyleCategories(outQml, colormap, dataKey);
  //      } catch (Exception e1) {
  //        // ignore, since the output still will be a valid tiff
  //        // THIS SHOULD BE LOGGED THOUGH
  //      }
  //
  //      //            int noValue = -2147483648; // Integer.MAX_VALUE;
  //      //            coverage =
  //      //                GeotoolsUtils.INSTANCE.stateToIntCoverage(
  //      //                    (IState) observation, locator, noValue, null);
  //    } else {
  //      // write QGIS style
  //      try {
  //        writeQgisStyleContinuous(outQml, observation, colormap, locator, scope);
  //      } catch (Exception e) {
  //        // ignore, since the output still will be a valid tiff
  //        // THIS SHOULD BE LOGGED THOUGH
  //      }
  //
  //      //            coverage =
  //      //                GeotoolsUtils.INSTANCE.stateToCoverage(
  //      //                    (IState) observation, locator, DataBuffer.TYPE_FLOAT, Float.NaN,
  // true,
  //      // null);
  //    }
  //
  //    if (format.equalsIgnoreCase("tiff")) {
  //      try {
  //
  //        File rasterFile = Utils.Files.changeExtension(out, "tiff");
  //        GeoTiffWriter writer = new GeoTiffWriter(rasterFile);
  //
  //        writer.setMetadataValue(
  //            Integer.toString(BaselineTIFFTagSet.TAG_SOFTWARE),
  //            "k.LAB (www.integratedmodelling.org)");
  //
  //        writer.write(coverage, null);
  //
  //        if (dir != null && addStyle) {
  //          if (!options.get(OPTION_DO_NOT_ZIP_MULTIPLE_FILES, Boolean.FALSE)) {
  //            File zip = Utils.Files.changeExtension(file, "zip");
  //            if (zip.exists()) {
  //              FileUtils.deleteQuietly(zip);
  //            }
  //            Utils.Zip.zip(zip, dir, false, false);
  //            file = zip;
  //            FileUtils.deleteQuietly(dir);
  //          } else {
  //            file = dir;
  //          }
  //        } else {
  //          file = rasterFile;
  //        }
  //        return true;
  //        //              return file;
  //      } catch (IOException e) {
  //        return false;
  //      }
  //    }
  //    //        }
  //    //      }
  //
  //    return false;
  //  }

  //  private void writeAuxXml(File auxFile, DataKey dataKey) throws Exception {
  //
  //    RasterAuxXml rasterAuxXml = new RasterAuxXml();
  //    rasterAuxXml.rasterBand = new PAMRasterBand();
  //    rasterAuxXml.rasterBand.band = 1;
  //    rasterAuxXml.rasterBand.attributeTable = new GDALRasterAttributeTable();
  //
  //    FieldDefn oidFieldDefn = new FieldDefn();
  //    oidFieldDefn.index = 0;
  //    oidFieldDefn.name = "OBJECTID";
  //    oidFieldDefn.type = 0;
  //    oidFieldDefn.usage = 0;
  //    rasterAuxXml.rasterBand.attributeTable.fieldDefnList.add(oidFieldDefn);
  //    FieldDefn valueFieldDefn = new FieldDefn();
  //    valueFieldDefn.index = 1;
  //    valueFieldDefn.name = "value";
  //    valueFieldDefn.type = 0;
  //    valueFieldDefn.usage = 0;
  //    rasterAuxXml.rasterBand.attributeTable.fieldDefnList.add(valueFieldDefn);
  //    FieldDefn labelFieldDefn = new FieldDefn();
  //    labelFieldDefn.index = 2;
  //    labelFieldDefn.name = "label";
  //    labelFieldDefn.type = 2;
  //    labelFieldDefn.usage = 0;
  //    rasterAuxXml.rasterBand.attributeTable.fieldDefnList.add(labelFieldDefn);
  //
  //    List<Pair<Integer, String>> values = dataKey.getAllValues();
  //    int index = 0;
  //    for (Pair<Integer, String> pair : values) {
  //      Integer code = pair.getFirst();
  //      String classString = pair.getSecond();
  //      Row row = new Row();
  //      row.index = index;
  //      row.fList.add(String.valueOf(index));
  //      row.fList.add(code.toString());
  //      row.fList.add(classString);
  //      rasterAuxXml.rasterBand.attributeTable.rowList.add(row);
  //      index++;
  //    }
  //
  //    JAXBContext context = JAXBContext.newInstance(RasterAuxXml.class);
  //    Marshaller marshaller = context.createMarshaller();
  //    marshaller.setProperty(Marshaller.JAXB_FORMATTED_OUTPUT, true);
  //    // StringWriter stringWriter = new StringWriter();
  //    marshaller.marshal(rasterAuxXml, auxFile);
  //    // System.out.println(stringWriter.toString());
  //  }
  //
  //  private void writeQgisStyleCategories(File qmlFile, Colormap colormap, DataKey dataKey)
  //      throws Exception {
  //
  //    Pair<RasterSymbolizer, String> rasterSymbolizerPair =
  //        Renderer.INSTANCE.getRasterSymbolizer(colormap, dataKey);
  //    RasterSymbolizer rasterSymbolizer = rasterSymbolizerPair.getFirst();
  //    ColorMap colorMap = rasterSymbolizer.getColorMap();
  //    ColorMapEntry[] colorMapEntries = colorMap.getColorMapEntries();
  //    HashMap<String, String> label2ColorMap = new HashMap<>();
  //    for (ColorMapEntry colorMapEntry : colorMapEntries) {
  //      String label = colorMapEntry.getLabel();
  //      String color = colorMapEntry.getColor().evaluate(null, String.class);
  //      label2ColorMap.put(label, color);
  //    }
  //
  //    String ind = "\t";
  //    StringBuilder sb = new StringBuilder();
  //    sb.append("<qgis>\n");
  //    sb.append(ind).append("<pipe>\n");
  //    sb.append(ind)
  //        .append(ind)
  //        .append(
  //            "<rasterrenderer band=\"1\" type=\"paletted\" alphaBand=\"-1\" opacity=\"1\"
  // nodataColor=\"\">\n");
  //    sb.append(ind).append(ind).append(ind).append("<colorPalette>\n");
  //    List<Pair<Integer, String>> values = dataKey.getAllValues();
  //    for (Pair<Integer, String> pair : values) {
  //      sb.append(ind).append(ind).append(ind).append(ind);
  //
  //      Integer code = pair.getFirst();
  //      String classString = pair.getSecond();
  //      String color = label2ColorMap.get(classString);
  //
  //      // <paletteEntry value="0" alpha="255" color="#7e7fef" label="cat0"/>
  //      sb.append(
  //          "<paletteEntry value=\""
  //              + code
  //              + "\" alpha=\"255\" color=\""
  //              + color
  //              + "\" label=\""
  //              + classString
  //              + "\"/>\n");
  //    }
  //    sb.append(ind).append(ind).append(ind).append("</colorPalette>\n");
  //    sb.append(ind).append(ind).append("</rasterrenderer>\n");
  //    sb.append(ind).append("</pipe>\n");
  //    sb.append("</qgis>\n");
  //
  //    FileUtils.writeStringToFile(qmlFile, sb.toString());
  //  }
  //
  //  private void writeQgisStyleContinuous(
  //      File qmlFile,
  //      Observation observation,
  //      Colormap colormap,
  //      Scheduler.Event locator,
  //      Scope scope)
  //      throws Exception {
  //
  //    var service =
  //        scope.getService(
  //            RuntimeService.class,
  //            s -> s.serviceId().equals(observation.getContextualizationData().getServiceId()));
  //    Histogram histogram =
  //        service.retrieveAsset(observation.getUrn(), locator, Histogram.class, scope);
  //
  //    double min = histogram.getMin();
  //    double max = histogram.getMax();
  //
  //    List<String> labels = Arrays.asList("" + min, "" + max);
  //    List<String> colors = Arrays.asList("#FFFFFF", "#000000");
  //    if (colormap != null) {
  //      labels = colormap.getEntries().stream().map(Colormap.Entry::getLabel).toList();
  //      colors = colormap.getEntries().stream().map(Colormap.Entry::getColor).toList();
  //    }
  //
  //    String ind = "\t";
  //    StringBuilder sb = new StringBuilder();
  //    sb.append("<qgis>\n");
  //    sb.append(ind).append("<pipe>\n");
  //    sb.append(ind)
  //        .append(ind)
  //        .append("<rasterrenderer band=\"1\" type=\"singlebandpseudocolor\"")
  //        .append(" classificationMax=\"")
  //        .append(max)
  //        .append("\"")
  //        .append(" classificationMin=\"")
  //        .append(min)
  //        .append("\"")
  //        .append(" alphaBand=\"-1\" opacity=\"1\" nodataColor=\"\">\n");
  //
  //    sb.append(ind).append(ind).append(ind).append("<rastershader>\n");
  //    sb.append(ind)
  //        .append(ind)
  //        .append(ind)
  //        .append(ind)
  //        .append("<colorrampshader ")
  //        .append(" minimumValue=\"")
  //        .append(min)
  //        .append("\"")
  //        .append(" maximumValue=\"")
  //        .append(max)
  //        .append("\"")
  //        .append(" colorRampType=\"INTERPOLATED\"")
  //        .append(" classificationMode=\"1\"")
  //        .append(" clip=\"0\"")
  //        .append(">\n");
  //    for (int i = 0; i < labels.size(); i++) {
  //      sb.append(ind).append(ind).append(ind).append(ind).append(ind);
  //
  //      String label = labels.get(i);
  //      String color = colors.get(i);
  //
  //      // <item color="#d7191c" value="846.487670898438" label="846,4877" alpha="255"/>
  //      sb.append(
  //          "<item color=\""
  //              + color
  //              + "\" value=\""
  //              + label
  //              + "\" label=\""
  //              + label
  //              + "\" alpha=\"255\"/>\n");
  //    }
  //    sb.append(ind).append(ind).append(ind).append(ind).append("</colorrampshader>\n");
  //    sb.append(ind).append(ind).append(ind).append("</rastershader>\n");
  //
  //    sb.append(ind).append(ind).append("</rasterrenderer>\n");
  //    sb.append(ind).append("</pipe>\n");
  //    sb.append("</qgis>\n");
  //
  //    Utils.Files.writeStringToFile(sb.toString(), qmlFile);
  //  }
  //
  //  private boolean writeAuxDbf(File auxDbfFile, DataKey dataKey) throws Exception {
  //
  //    DbaseFileHeader header = new DbaseFileHeader();
  //    header.addColumn("Value", 'N', 10, 0);
  //    int stringLimit = 100;
  //    header.addColumn("Label", 'C', stringLimit, 0);
  //
  //    List<Pair<Integer, String>> values = dataKey.getAllValues();
  //    header.setNumRecords(values.size());
  //
  //    try (FileOutputStream fout = new FileOutputStream(auxDbfFile)) {
  //      DbaseFileWriter dbf = new DbaseFileWriter(header, fout.getChannel(),
  // StandardCharsets.UTF_8);
  //      for (Pair<Integer, String> pair : values) {
  //        Integer code = pair.getFirst();
  //        String classString = pair.getSecond();
  //        if (classString.length() > stringLimit) {
  //          classString = classString.substring(0, stringLimit);
  //        }
  //        dbf.write(new Object[] {code, classString});
  //      }
  //      dbf.close();
  //    }
  //    return true;
  //  }
}
