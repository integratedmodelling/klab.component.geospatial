package org.integratedmodelling.geospatial.adapters;

import java.io.File;
import java.io.IOException;
import java.util.Locale;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.scope.*;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.ResourceSet;
import org.integratedmodelling.klab.api.services.resources.adapters.*;
import org.integratedmodelling.klab.api.services.runtime.Notification;

@ResourceAdapter(name = "geojson", type = Artifact.Type.OBJECT, version = Version.CURRENT)
public class GeoJsonAdapter {
  static Resource describe(File file) throws IOException {
    var envelope = FeatureWriter.extent(FeatureWriter.JSON.readTree(file));
    Geometry geometry = envelope.isNull() ? Geometry.create("s2")
        : Geometry.create("s2(1){proj=EPSG:4326,bbox=[" + envelope.getMinX() + " " + envelope.getMaxX()
            + " " + envelope.getMinY() + " " + envelope.getMaxY() + "]}");
    return GeospatialFiles.file(file, "geojson", Artifact.Type.OBJECT, geometry).build();
  }

  private static File file(Resource resource) {
    return resource.getLocalFiles().stream().filter(f -> {
      var name = f.getName().toLowerCase(Locale.ROOT);
      return f.isFile() && (name.endsWith(".json") || name.endsWith(".geojson"));
    }).findFirst().orElseThrow(() -> new IllegalArgumentException("Missing GeoJSON file"));
  }

  @Importer(schema = "file", knowledgeClass = KlabAsset.KnowledgeClass.RESOURCE, description = "Import GeoJSON features",
      mediaType = "application/geo+json", fileExtensions = {"geojson", "json"})
  public static ResourceSet importFile(File file, ResourcesService service, UserScope scope) throws Exception {
    return GeospatialFiles.ingest(describe(file), service, scope);
  }

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource) {
    try { describe(file(resource)); return Notification.info("GeoJSON imported.", Notification.Outcome.Success); }
    catch (Exception failure) { return Notification.error("Invalid GeoJSON: " + failure.getMessage()); }
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Data.Builder output, Geometry geometry, Observable observable, ContextScope scope)
      throws IOException {
    var writer = new FeatureWriter(output, observable, geometry, scope, resource.getUrn());
    for (var feature : FeatureWriter.features(FeatureWriter.JSON.readTree(file(resource)))) writer.write(feature, "");
  }
}
