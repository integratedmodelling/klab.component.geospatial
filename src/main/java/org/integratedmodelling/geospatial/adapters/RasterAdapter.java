package org.integratedmodelling.geospatial.adapters;

import java.util.Set;
import org.geotools.api.coverage.grid.GridCoverage;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.services.resources.adapters.Importer;
import org.integratedmodelling.klab.api.services.resources.adapters.Parameter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;

/**
 * File-based rasters, not embeddable. The implementation should enable promotion to STAC or WCS on
 * publication to shared services, so that it can become embeddable.
 */
@ResourceAdapter(
    name = "raster",
    version = Version.CURRENT,
    type = Artifact.Type.NUMBER,
    fillCurve = Data.FillCurve.D2_XY,
    parameters = {
      @Parameter(name = RasterAdapter.NODATA_PARAM, type = Artifact.Type.NUMBER, optional = true,
          urnParameter = true, description = "Override the source NoData value"),
      @Parameter(name = RasterAdapter.BAND_PARAM, type = Artifact.Type.NUMBER, optional = true,
          urnParameter = true, description = "Zero-based band"),
      @Parameter(name = RasterAdapter.BANDMIXER_PARAM, type = Artifact.Type.TEXT, optional = true,
          urnParameter = true, description = "Band mixing operation"),
      @Parameter(name = RasterAdapter.INTERPOLATION_PARAM, type = Artifact.Type.TEXT, optional = true,
          urnParameter = true, description = "Resampling method"),
      @Parameter(name = RasterAdapter.TRANSFORM_PARAM, type = Artifact.Type.TEXT, optional = true,
          urnParameter = true, description = "Transformation of valid samples")
    })
public class RasterAdapter {

  public static final String NODATA_PARAM = "noData";
  public static final String BAND_PARAM = "band";
  public static final String INTERPOLATION_PARAM = "interpolation";
  public static final String TRANSFORM_PARAM = "transform";
  public static final String BANDMIXER_PARAM = "bandmixer";

  /** All recognized primary file extensions. */
  public static Set<String> fileExtensions = Set.of("tif", "tiff");

  /** All recognized secondary file extensions */
  public static Set<String> secondaryFileExtensions =
      Set.of("tfw", "prj", "tif.ovr", "tif.aux.xml", "txt", "pdf");

  /** Interpolation type for metadata */
  public static final String INTERPOLATION_TYPE_FIELD = "interpolation";

  /** Safe interpolation types with ImageN name equivalent */
  public enum Interpolation {
    BILINEAR("bilinear"),
    NEAREST_NEIGHBOR("nearest"),
    BICUBIC("bicubic"),
    BICUBIC2("bicubic2");

    public String field;

    Interpolation(String fieldName) {
      this.field = fieldName;
    }

    public static Interpolation getDefaultForType(Observable semantics) {
      return switch (semantics.getContextualization()) {
        case QUANTIFICATION, MEASURE, VALUATION, TRANSFORMATION -> Interpolation.BICUBIC;
        case CATEGORIZATION, VERIFICATION, DETECTION -> Interpolation.NEAREST_NEIGHBOR;
        case VOID,
            INSTANTIATION,
            SIMULATION,
            ACKNOWLEDGEMENT,
            CONNECTION,
            CLASSIFICATION,
            CHARACTERIZATION ->
            throw new IllegalArgumentException(
                "Cannot interpolate data for " + semantics.getContextualization() + " observations");
      };
    }

    public static Interpolation fromField(String field) {
      for (Interpolation it : Interpolation.values()) {
        if (it.field.equalsIgnoreCase(field) || it.name().replace('_', '-').equalsIgnoreCase(field)) {
          return it;
        }
      }
      throw new IllegalArgumentException("Unknown interpolation type field: " + field);
    }
  }

  @ResourceAdapter.Encoder
  public void encode(
      Resource resource,
      Urn urn,
      @KlabFunction.Output Storage.DoubleScanner builder,
      Geometry geometry,
      Observable observable,
      ContextScope scope) {
    var overrides = Parameters.<String>create(urn.getParameters());
    var encoder = RasterEncoder.INSTANCE;
    encoder.encodeFile(resource, overrides, encoder.sourceFile(resource), geometry, builder, scope);
  }

  @Importer(
      schema = "geotiff.import",
      knowledgeClass = KlabAsset.KnowledgeClass.RESOURCE,
      description = "Imports a raster resource",
      mediaType = "image/tiff;application=geotiff",
      fileExtensions = {"tif", "tiff"})
  public static org.integratedmodelling.klab.api.services.resources.ResourceSet importGeotiff(java.io.File file,
      org.integratedmodelling.klab.api.services.ResourcesService service,
      org.integratedmodelling.klab.api.scope.UserScope scope) throws Exception {
    return GeospatialFiles.ingest(GeospatialFiles.raster(file), service, scope);
  }

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validateImported(Resource resource) {
    try {
      GeospatialFiles.raster(RasterEncoder.INSTANCE.sourceFile(resource));
      return Notification.info("Raster imported.", Notification.Outcome.Success);
    } catch (RuntimeException failure) {
      return Notification.error("Invalid raster: " + failure.getMessage());
    }
  }
}
