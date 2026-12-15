package org.integratedmodelling.geospatial.adapters;

import java.net.URI;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.resources.adapters.Parameter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;

@ResourceAdapter(name = "cog", type = Artifact.Type.NUMBER, version = Version.CURRENT, embeddable = true,
    minSizeForSplitting = 1000000L, fillCurve = Data.FillCurve.D2_XY, parameters = {
      @Parameter(name = "url", type = Artifact.Type.TEXT, description = "Cloud Optimized GeoTIFF HTTP(S) URL or S3 object URI"),
      @Parameter(name = "band", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Zero-based raster band"),
      @Parameter(name = "bandmixer", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Raster band reduction"),
      @Parameter(name = "nodata", type = Artifact.Type.NUMBER, optional = true, urnParameter = true, description = "Override source NoData"),
      @Parameter(name = "interpolation", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Raster interpolation"),
      @Parameter(name = "transform", type = Artifact.Type.TEXT, optional = true, urnParameter = true, description = "Expression to transform raster values"),
      @Parameter(name = "credentialId", type = Artifact.Type.TEXT, optional = true, description = "HTTP credential set ID or name"),
      @Parameter(name = "s3CredentialId", type = Artifact.Type.TEXT, optional = true, description = "S3 credential set ID or name"),
      @Parameter(name = "s3Region", type = Artifact.Type.TEXT, optional = true, description = "S3 signing region"),
      @Parameter(name = "s3Endpoint", type = Artifact.Type.URL, optional = true, description = "HTTP prefix for s3 bucket/key addressing")
    })
public class CogAdapter {
  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource, Scope scope) {
    try {
      validate(source(resource, "url"), resource, scope);
      return Notification.info("COG metadata available", Notification.Outcome.Success);
    } catch (Exception failure) {
      return Notification.error(failure.getMessage());
    }
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Urn urn, @KlabFunction.Output Storage.DoubleScanner output,
      Geometry geometry, ContextScope scope) throws Exception {
    encode(source(resource, "url"), resource, urn, output, geometry, scope);
  }

  static URI source(Resource resource, String parameter) {
    String url = StacAssetSelection.nonblank(resource.getParameters().get(parameter, String.class));
    if (url == null) throw new IllegalArgumentException("Missing COG " + parameter);
    return URI.create(url);
  }

  static void validate(URI uri, Resource resource, Scope scope) throws Exception {
    CogReader.inspect(uri, StacAccess.create(scope, uri, resource.getParameters()));
  }

  static void encode(URI uri, Resource resource, Urn urn, Storage.DoubleScanner output,
      Geometry geometry, Scope scope) throws Exception {
    if (output == null) throw new IllegalArgumentException("COG requires a numeric output grid");
    var overrides = Parameters.<String>create(urn.getParameters());
    var mosaic = new RasterEncoder.Mosaic(geometry);
    CogReader.read(uri, geometry, StacAccess.create(scope, uri, resource.getParameters()),
        coverage -> mosaic.add(coverage, resource, overrides, null));
    mosaic.write(resource, overrides, output);
  }
}
