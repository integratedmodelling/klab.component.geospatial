package org.integratedmodelling.geospatial.library;

import it.geosolutions.imageio.plugins.tiff.PrivateTIFFTagSet;
import it.geosolutions.imageio.plugins.tiff.TIFFField;
import it.geosolutions.imageio.plugins.tiff.TIFFTag;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFIFD;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageMetadata;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageWriterSpi;
import java.awt.geom.AffineTransform;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import javax.imageio.IIOImage;
import javax.imageio.ImageTypeSpecifier;
import javax.imageio.stream.FileImageOutputStream;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamException;
import org.geotools.api.metadata.spatial.PixelOrientation;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.io.imageio.geotiff.CRS2GeoTiffMetadataAdapter;
import org.geotools.coverage.grid.io.imageio.geotiff.GeoTiffConstants;
import org.geotools.coverage.util.CoverageUtilities;
import org.geotools.gce.geotiff.GeoTiffWriteParams;
import org.geotools.gce.geotiff.GeoTiffWriter;
import org.geotools.referencing.CRS;
import org.geotools.referencing.operation.matrix.XAffineTransform;

/** Writes one observation band, including the GDAL fields used by standalone raster readers. */
final class ObservationGeoTiff {
  private ObservationGeoTiff() {}

  static void write(File file, GridCoverage2D coverage, Map<String, String> tags, String unit)
      throws IOException {
    var grid = coverage.getGridGeometry();
    var crs = grid.getCoordinateReferenceSystem2D();
    var geo = new CRS2GeoTiffMetadataAdapter(crs).parseCoordinateReferenceSystem();
    var corner = new AffineTransform((AffineTransform) grid.getGridToCRS2D(PixelOrientation.UPPER_LEFT));
    var range = grid.getGridRange2D();
    corner.translate(range.x, range.y);
    // Follow GeoTiffWriter's default file axis order, including latitude-first CRSs.
    if (XAffineTransform.getSwapXY(corner) == -1 || CRS.getAxisOrder(crs) == CRS.AxisOrder.NORTH_EAST) {
      corner.preConcatenate(CoverageUtilities.AXES_SWAP);
    }
    geo.addGeoShortParam(GeoTiffConstants.GTRasterTypeGeoKey, GeoTiffConstants.RasterPixelIsArea);
    geo.setModelTransformation(corner);
    geo.setTiffTagsMetadata(tags);

    var image = coverage.getRenderedImage();
    var writer = new TIFFImageWriterSpi().createWriterInstance();
    try (var stream = new FileImageOutputStream(file)) {
      var params = new GeoTiffWriteParams().getAdaptee();
      var metadata = (TIFFImageMetadata) GeoTiffWriter.createGeoTiffIIOMetadata(
          writer, ImageTypeSpecifier.createFromRenderedImage(image), geo, params);
      var directory = metadata.getRootIFD();
      // stateToCoverage fills invalid and unvisited cells with floating-point NaN.
      ascii(directory, PrivateTIFFTagSet.TAG_GDAL_NODATA, "nan");
      if (unit != null && !unit.isBlank()) {
        ascii(directory, PrivateTIFFTagSet.TAG_GDAL_METADATA, unitMetadata(unit));
      }
      writer.setOutput(stream);
      writer.write(writer.getDefaultStreamMetadata(params), new IIOImage(image, null, metadata), params);
    } finally {
      writer.dispose();
    }
  }

  private static void ascii(TIFFIFD directory, int number, String value) {
    var tag = PrivateTIFFTagSet.getInstance().getTag(number);
    directory.addTIFFField(new TIFFField(tag, TIFFTag.TIFF_ASCII, 1, new String[]{value}));
  }

  private static String unitMetadata(String unit) throws IOException {
    // TIFF ASCII fields need character references for non-ASCII units such as square metres.
    var bytes = new ByteArrayOutputStream();
    try {
      var xml = XMLOutputFactory.newFactory().createXMLStreamWriter(bytes, StandardCharsets.US_ASCII.name());
      xml.writeStartElement("GDALMetadata");
      xml.writeStartElement("Item");
      xml.writeAttribute("name", "UNITTYPE");
      xml.writeAttribute("sample", "0");
      xml.writeAttribute("role", "unittype");
      xml.writeCharacters(unit);
      xml.writeEndElement();
      xml.writeEndElement();
      xml.close();
    } catch (XMLStreamException e) {
      throw new IOException("Cannot encode GeoTIFF band unit", e);
    }
    return bytes.toString(StandardCharsets.US_ASCII);
  }
}
