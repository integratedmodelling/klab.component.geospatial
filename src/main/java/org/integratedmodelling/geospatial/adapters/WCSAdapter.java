package org.integratedmodelling.geospatial.adapters;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.cache.Weigher;
import org.geotools.api.coverage.grid.GridCoverage;
import java.io.File;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.integratedmodelling.common.knowledge.GeometryRepository;
import org.integratedmodelling.common.logging.Logging;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.geospatial.adapters.wcs.WCSServiceManager;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.collections.Triple;
import org.integratedmodelling.klab.api.configuration.Configuration;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Storage;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.exceptions.KlabIOException;
import org.integratedmodelling.klab.api.exceptions.KlabInternalErrorException;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.scope.SessionScope;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.resources.adapters.Parameter;
import org.integratedmodelling.klab.api.services.resources.adapters.ResourceAdapter;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.scale.space.ProjectionImpl;
import org.integratedmodelling.klab.utilities.Utils;

/**
 * WCS layer adapter. Keeps a size-bound cache of downloaded TIFFs to optimize transfers. NOTE: the
 * cache only works if the geometry asked for is the same object, so it should be instantiated using
 * {@link GeometryRepository} and not directly.
 *
 * <p>WCS is service-bound so it's embeddable.
 *
 * @author Ferd
 */
@ResourceAdapter(
    name = "wcs",
    version = Version.CURRENT,
    type = Artifact.Type.NUMBER,
    embeddable = true,
    fillCurve = Data.FillCurve.D2_XY,
    minSizeForSplitting =
        1000000L, // TODO for now; could become configurable through runtime properties
    parameters = {
      @Parameter(name = "credentialId", type = Artifact.Type.TEXT, optional = true,
          description = "WCS credential set ID or name"),
      @Parameter(
          name = "serviceUrl",
          type = Artifact.Type.URL,
          description = "Base URL of the WCS service"),
      @Parameter(
          name = "wcsIdentifier",
          type = Artifact.Type.TEXT,
          description = "Identifier of the WCS resource, including namespace when applicable"),
      @Parameter(
          name = "wcsVersion",
          type = Artifact.Type.TEXT,
          description = "The WCS version to use when connecting to the resource"),
      @Parameter(name = "coverageVersion", type = Artifact.Type.TEXT, optional = true,
          description = "GetCoverage version override for endpoints that require mixed-version requests"),
      @Parameter(
          name = "transform",
          type = Artifact.Type.TEXT,
          description = "An optional expression to transform the result values",
          urnParameter = true,
          optional = true),
      @Parameter(
          name = "nodata",
          type = Artifact.Type.NUMBER,
          description =
              "The value used as no-data throughout the raster. Overrides any specification in the original file",
          urnParameter = true,
          optional = true),
      @Parameter(
          name = "band",
          type = Artifact.Type.NUMBER,
          urnParameter = true,
          description = "The band to extract from the result coverage. Default is band 0",
          optional = true),
      @Parameter(
          name = "bandMixer",
          type = Artifact.Type.TEXT,
          description =
              "Retrieve all bands and mix them to obtain the result based on this expression",
          optional = true),
      @Parameter(
          name = "interpolation",
          type = Artifact.Type.ENUM,
          urnParameter = true,
          enumValues = {"bicubic", "bilinear", "bicubic2", "nearest-neighbor"},
          description = "An optional interpolation type to use when rescaling",
          optional = true)
    })
public class WCSAdapter {

  static Map<String, WCSServiceManager> services = new HashMap<>();
  private static final long CACHE_BYTES = 100L * 1024 * 1024;
  private record Key(WCSServiceManager.WCSLayer layer, Version version, String geometry) {}
  private static final class CachedFile {
    final File file;
    int references = 1;
    CachedFile(File file) { this.file = file; }
    synchronized CachedFile retain() { references++; return this; }
    synchronized void release() {
      if (--references == 0) Utils.Files.deleteQuietly(file);
    }
  }
  private final com.google.common.cache.Cache<Key,CachedFile> files = CacheBuilder.newBuilder()
      .maximumWeight(CACHE_BYTES)
      .weigher((Weigher<Key,CachedFile>) (key, entry) -> Math.toIntExact(entry.file.length()))
      .expireAfterAccess(java.time.Duration.ofHours(2))
      .removalListener((com.google.common.cache.RemovalNotification<Key,CachedFile> entry) -> entry.getValue().release())
      .build();

  private CachedFile coverage(WCSServiceManager.WCSLayer layer, Version version, Geometry geometry, boolean cache) {
    var key = new Key(layer, version, geometry.encode());
    if (cache) synchronized (files) {
      var existing = files.getIfPresent(key);
      if (existing != null) return existing.retain();
    }
    var url = layer.buildRetrieveUrl(version, geometry, null);
    try (var input = layer.openCoverage(url)) {
      var result = new CachedFile(getAdjustedCoverage(input, geometry));
      if (cache && result.file.length() <= CACHE_BYTES) {
        synchronized (files) { files.put(key, result.retain()); }
      }
      return result;
    } catch (java.io.IOException failure) { throw new KlabIOException(failure); }
  }

  /**
   * Get the service handler for the passed service URL and version.
   *
   * @param serviceUrl
   * @param version
   * @return a WCS service. Inspect for errors before using.
   */
  public static WCSServiceManager getService(String serviceUrl, Version version) {
    return getService(serviceUrl, version, null);
  }

  public static WCSServiceManager getService(String serviceUrl, Version version, Scope scope) {
    return getService(serviceUrl, version, scope, null);
  }

  private static synchronized WCSServiceManager getService(String serviceUrl, Version version, Scope scope, String credentialId) {

    var key = serviceUrl + ":" + version;
    boolean cache = credentialId == null && !AdapterCredentials.authenticated(scope);
    if (cache && services.containsKey(key)) {
      return services.get(key);
    }

    Logging.INSTANCE.info(
        "Attempting to connect to WCS service at " + serviceUrl + " version " + version + " ...");
    WCSServiceManager ret = credentialId == null ? new WCSServiceManager(serviceUrl, version, scope)
        : new WCSServiceManager(serviceUrl, version, scope, credentialId);
    if (!ret.hasErrors()) {
      Logging.INSTANCE.info(
          "Connected to WCS service at " + serviceUrl + " version " + version + ".");
      if (cache) services.put(key, ret);
    } else {
      Logging.INSTANCE.info(
          "Unable to connect to WCS service at " + serviceUrl + " version " + version + ".");
    }
    return ret;
  }

  @ResourceAdapter.Type
  public Artifact.Type getType(Resource resource) {
    // TODO check the asset types - for now assume it's numbers from WCS since they are coverages
    // essentially numbers
    return Artifact.Type.NUMBER;
  }

  @ResourceAdapter.BatchIngestor
  public List<Resource> importCatalog(URL serviceUrl, SessionScope scope) {
    var service = getService(serviceUrl.toString(), Version.create("2.0.1"), scope);
    if (service.hasErrors()) service = getService(serviceUrl.toString(), Version.create("1.0.0"), scope);
    if (service.hasErrors()) throw new KlabIOException("Cannot discover WCS at " + serviceUrl.getHost());
    var ret = new ArrayList<Resource>();
    for (var layer : service.getLayers()) {
      ret.add(Resource.builder(Urn.UNDEFINED_URN).withAdapterType("wcs").withType(Artifact.Type.NUMBER)
          .withLocalName(layer.getName()).withResourceVersion(Version.create("1.0.0")).withGeometry(layer.getGeometry())
          .withParameter("serviceUrl", serviceUrl.toString()).withParameter("wcsVersion", service.getServiceVersion().toString())
          .withParameter("wcsIdentifier", layer.getName()).build());
    }
    return ret;
  }

  @ResourceAdapter.Encoder
  public void encode(
      Resource resource,
      Urn urn,
      @KlabFunction.Output Storage.DoubleScanner builder,
      Geometry geometry,
      Observable observable,
      ContextScope scope) {

    WCSServiceManager service =
        getService(
            resource.getParameters().get("serviceUrl", String.class),
            Version.create(resource.getParameters().get("wcsVersion", String.class)), scope, credentialId(resource));
    var layer = service.getLayer(resource.getParameters().get("wcsIdentifier", String.class));

    if (layer == null) throw new KlabIOException("Cannot access WCS layer " + resource.getParameters().get("wcsIdentifier"));
    var overrides = Parameters.<String>create(urn.getParameters());
    var configured = resource.getParameters().get("coverageVersion", String.class);
    var transfer = configured == null ? service.getServiceVersion() : Version.create(configured);
    var cached = coverage(layer, transfer, geometry, !AdapterCredentials.authenticated(scope) && credentialId(resource) == null);
    try {
      RasterEncoder.INSTANCE.withFileCoverage(cached.file, image -> {
        RasterEncoder.INSTANCE.encodeFromCoverage(resource, overrides, image, geometry, builder, scope,
            band -> layer.getNodata(band).stream().mapToDouble(Double::doubleValue).toArray());
        return null;
      });
    } finally { cached.release(); }
  }

  private static String credentialId(Resource resource) {
    return StacAssetSelection.nonblank(resource.getParameters().get("credentialId", String.class));
  }

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validateImported(Resource resource, Scope scope) {
    try {
      var serviceUrl = resource.getParameters().get("serviceUrl", String.class);
      var version = Version.create(resource.getParameters().get("wcsVersion", String.class));
      WCSServiceManager service = getService(serviceUrl, version, scope, credentialId(resource));
      if (service == null) {
        return Notification.warning("Unable to connect to WCS service at " + serviceUrl);
      }
      var layer = service.getLayer(resource.getParameters().get("wcsIdentifier", String.class));
      if (layer == null) {
        return Notification.warning(
            "Unable to find WCS layer "
                + resource.getParameters().get("wcsIdentifier", String.class)
                + " out of "
                + service.getLayers().size());
      }
      return Notification.info(
          "WCS layer " + layer.getName() + " found in service.", Notification.Outcome.Success);
    } catch (Throwable e) {
      return Notification.error(
          "Import caused an exception: " + e.getMessage(), e, Notification.Outcome.Failure);
    }
  }


  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.PreContextualization)
  public Notification preContextualization(Resource resource, ContextScope scope) {
    var serviceUrl = resource.getParameters().get("serviceUrl", String.class);
    var version = Version.create(resource.getParameters().get("wcsVersion", String.class));
    WCSServiceManager service = getService(serviceUrl, version, scope, credentialId(resource));
    if (service == null) {
      return Notification.warning("Unable to connect to WCS service at " + serviceUrl);
    }
    var layer = service.getLayer(resource.getParameters().get("wcsIdentifier", String.class));
    if (layer == null) {
      return Notification.warning(
          "Unable to find WCS layer "
              + resource.getParameters().get("wcsIdentifier", String.class)
              + " out of "
              + service.getLayers().size());
    }
    return Notification.info(
        "WCS layer " + layer.getName() + " found in service.", Notification.Outcome.Success);
  }

  public static File getAdjustedCoverage(String url, Geometry geometry) {
    try (InputStream input = new URL(url).openStream()) {
      return getAdjustedCoverage(input, geometry);
    } catch (Throwable e) {
      throw new KlabIOException(e);
    }
  }

  public static File getAdjustedCoverage(InputStream input, Geometry geometry) {

    java.nio.file.Path file = null;
    try {
      var stream = new java.io.PushbackInputStream(input, 4);
      byte[] magic = stream.readNBytes(4);
      boolean little = magic.length == 4 && magic[0] == 'I' && magic[1] == 'I' && (magic[2] == 42 || magic[2] == 43) && magic[3] == 0;
      boolean big = magic.length == 4 && magic[0] == 'M' && magic[1] == 'M' && magic[2] == 0 && (magic[3] == 42 || magic[3] == 43);
      if (!little && !big) throw new java.io.IOException("WCS GetCoverage did not return a TIFF");
      stream.unread(magic);
      file = Files.createTempFile("klab-wcs-", ".tiff");
      Files.copy(stream, file, StandardCopyOption.REPLACE_EXISTING);
      file.toFile().deleteOnExit();
      return file.toFile();
    } catch (java.io.IOException failure) {
      if (file != null) try { Files.deleteIfExists(file); } catch (java.io.IOException cleanup) { failure.addSuppressed(cleanup); }
      throw new KlabIOException(failure);
    }
  }

}
