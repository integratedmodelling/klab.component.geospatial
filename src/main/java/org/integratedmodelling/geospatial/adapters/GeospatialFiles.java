package org.integratedmodelling.geospatial.adapters;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import org.geotools.referencing.CRS;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.UserScope;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.ResourceSet;
import org.integratedmodelling.klab.services.base.BaseService;

final class GeospatialFiles {
  private GeospatialFiles() {}

  static Resource.Builder file(File file, String adapter, Artifact.Type type, Geometry geometry) {
    if (!file.isFile() || !file.canRead()) throw new IllegalArgumentException("Cannot read " + file);
    return Resource.builder(Urn.UNDEFINED_URN).withLocalName(file.getName()).withAdapterType(adapter)
        .withResourceVersion(Version.create("1.0.0")).withResourceTimestamp(file.lastModified())
        .withType(type).withGeometry(geometry).addLocalResourcePath(file.getAbsolutePath());
  }

  static Resource raster(File file) {
    return RasterEncoder.INSTANCE.withFileCoverage(file, coverage -> {
      var envelope = coverage.getEnvelope2D();
      String crs;
      try { crs = CRS.lookupIdentifier(coverage.getCoordinateReferenceSystem2D(), true); }
      catch (Exception e) { throw new IllegalArgumentException("Cannot identify the GeoTIFF CRS", e); }
      if (crs == null) throw new IllegalArgumentException("The GeoTIFF needs a CRS recognized by k.LAB");
      var grid = coverage.getGridGeometry().getGridRange2D();
      var geometry = Geometry.create("S2(" + grid.width + "," + grid.height + "){proj=" + crs + ",bbox=["
          + envelope.getMinX() + " " + envelope.getMaxX() + " " + envelope.getMinY() + " " + envelope.getMaxY() + "]}");
      var resource = file(file, "raster", Artifact.Type.NUMBER, geometry);
      var dimensions = new ArrayList<String>();
      for (var dimension : coverage.getSampleDimensions()) dimensions.add(dimension.getDescription().toString());
      resource.withMetadata("bands", dimensions).withMetadata("bandCount", dimensions.size());
      String name = file.getName();
      String stem = name.substring(0, name.lastIndexOf('.'));
      for (String extension : List.of(".tfw", ".prj", ".wld", ".ovr", ".aux.xml")) {
        String base = extension.equals(".ovr") || extension.equals(".aux.xml") ? name : stem;
        var sidecar = new File(file.getAbsoluteFile().getParentFile(), base + extension);
        if (sidecar.isFile()) resource.addLocalResourcePath(sidecar.getAbsolutePath());
      }
      return resource.build();
    });
  }

  static ResourceSet ingest(Resource resource, ResourcesService service, UserScope scope) throws Exception {
    if (!(service instanceof BaseService host)) {
      throw new IllegalStateException("File import requires the hosting Resources service");
    }
    var root = BaseService.getConfigurationSubdirectory(host.startupOptions(), "geospatial/files").toPath();
    var retained = retain(resource.getLocalFiles(), root);
    resource.getLocalFiles().clear();
    resource.getLocalFiles().addAll(retained);
    return service.importResource(resource, scope).get();
  }

  /** Publish the primary file and its sidecars together before the catalogue can refer to them. */
  static List<File> retain(List<File> sources, Path root) throws IOException {
    var main = sources.getFirst().getName();
    var stem = main.substring(0, main.lastIndexOf('.'));
    Files.createDirectories(root);
    var staging = Files.createTempDirectory(root, ".import-");
    try {
      var dataset = sha256();
      var names = new ArrayList<String>();
      for (File source : sources) {
        String name = "data" + source.getName().substring(stem.length()).toLowerCase(Locale.ROOT);
        var content = sha256();
        try (var bytes = new DigestInputStream(Files.newInputStream(source.toPath()), content)) {
          Files.copy(bytes, staging.resolve(name));
        }
        names.add(name);
        dataset.update(name.getBytes(StandardCharsets.UTF_8));
        dataset.update((byte) 0);
        dataset.update(content.digest());
      }
      Path destination = root.resolve(HexFormat.of().formatHex(dataset.digest()));
      if (!Files.isDirectory(destination)) {
        try {
          Files.move(staging, destination, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException race) {
          // A concurrent import may have already published the same immutable dataset.
          if (!Files.isDirectory(destination)) throw race;
        }
      }
      return names.stream().map(name -> destination.resolve(name).toFile()).toList();
    } finally {
      if (Files.exists(staging)) {
        try (var entries = Files.list(staging)) {
          for (var entry : entries.toList()) Files.delete(entry);
        }
        Files.delete(staging);
      }
    }
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException(impossible);
    }
  }
}
