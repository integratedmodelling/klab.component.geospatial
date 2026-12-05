package org.integratedmodelling.geospatial.library;

import static org.junit.jupiter.api.Assertions.*;

import it.geosolutions.imageio.plugins.tiff.BaselineTIFFTagSet;
import it.geosolutions.imageio.plugins.tiff.PrivateTIFFTagSet;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageMetadata;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageReaderSpi;
import java.io.StringReader;
import java.nio.file.Path;
import java.util.Map;
import javax.imageio.stream.FileImageInputStream;
import javax.xml.parsers.DocumentBuilderFactory;
import org.geotools.coverage.grid.GridCoverageFactory;
import org.geotools.geometry.jts.ReferencedEnvelope;
import org.geotools.referencing.CRS;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Element;
import org.xml.sax.InputSource;

class ObservationGeoTiffTest {
  @TempDir Path temp;

  private TIFFImageMetadata readBack(String unit, Map<String, String> tags) throws Exception {
    var bounds = new ReferencedEnvelope(0, 2, 0, 1, CRS.decode("EPSG:3857"));
    var coverage = new GridCoverageFactory().create("band", new float[][] {{0, Float.NaN}}, bounds);
    var file = temp.resolve("observation.tif").toFile();
    ObservationGeoTiff.write(file, coverage, tags, unit);
    var reader = new TIFFImageReaderSpi().createReaderInstance();
    try (var stream = new FileImageInputStream(file)) {
      reader.setInput(stream);
      var image = reader.read(0);
      assertEquals(0, image.getRaster().getSampleDouble(0, 0, 0));
      assertTrue(Double.isNaN(image.getRaster().getSampleDouble(1, 0, 0)));
      var metadata = (TIFFImageMetadata) reader.getImageMetadata(0);
      assertEquals("nan", metadata.getTIFFField(PrivateTIFFTagSet.TAG_GDAL_NODATA).getAsString(0));
      return metadata;
    } finally {
      reader.dispose();
    }
  }

  @Test void bandUnitSurvivesAsciiAndXmlEncoding() throws Exception {
    var unit = "m² & µm";
    var metadata = readBack(unit, Map.of());
    var xml = metadata.getTIFFField(PrivateTIFFTagSet.TAG_GDAL_METADATA).getAsString(0);
    var root = DocumentBuilderFactory.newInstance().newDocumentBuilder()
        .parse(new InputSource(new StringReader(xml))).getDocumentElement();
    var item = (Element) root.getElementsByTagName("Item").item(0);
    assertEquals("GDALMetadata", root.getTagName());
    assertEquals("0", item.getAttribute("sample"));
    assertEquals("unittype", item.getAttribute("role"));
    assertEquals(unit, item.getTextContent());
  }

  @Test void unitlessCategoryKeepsItsDescription() throws Exception {
    var key = "{\"categories\":{\"0\":\"water\"}}";
    int description = BaselineTIFFTagSet.TAG_IMAGE_DESCRIPTION;
    var metadata = readBack(null, Map.of(Integer.toString(description), key));
    assertNull(metadata.getTIFFField(PrivateTIFFTagSet.TAG_GDAL_METADATA));
    assertEquals(key, metadata.getTIFFField(description).getAsString(0));
  }
}
