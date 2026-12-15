package org.integratedmodelling.geospatial.adapters.wcs;

import com.github.underscore.U;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.apache.commons.io.IOUtils;
import org.apache.commons.jxpath.JXPathContext;
import org.integratedmodelling.common.authentication.Authorization;
import org.integratedmodelling.geospatial.adapters.AdapterCredentials;
import org.integratedmodelling.common.knowledge.GeometryRepository;
import org.integratedmodelling.common.logging.Logging;
import org.integratedmodelling.geospatial.adapters.RasterAdapter;
import org.integratedmodelling.klab.api.authentication.ExternalAuthenticationCredentials;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.data.mediation.NumericRange;
import org.integratedmodelling.klab.api.exceptions.KlabInternalErrorException;
import org.integratedmodelling.klab.api.exceptions.KlabIOException;
import org.integratedmodelling.klab.api.exceptions.KlabUnimplementedException;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.geometry.impl.GeometryBuilder;
import org.integratedmodelling.klab.api.knowledge.observation.scale.space.Envelope;
import org.integratedmodelling.klab.api.knowledge.observation.scale.space.Projection;
import org.integratedmodelling.klab.api.knowledge.observation.scale.time.TemporalExtension;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.scale.space.ProjectionImpl;
import org.integratedmodelling.klab.utilities.Utils;

public class WCSServiceManager {

  public static final String WGS84_BOUNDING_BOX = "ows:WGS84BoundingBox";
  public static final String IDENTIFIER = "ows:Identifier";
  public static final String CRS = "crs";
  public static final String INFINITY = "Infinity";
  public static final String NULL_VALUE = "NullValue";
  public static final String LOWER_CORNER = "ows:LowerCorner";
  public static final String UPPER_CORNER = "ows:UpperCorner";
  public static final String SUPPORTED_CRS = "ows:SupportedCRS";
  public static final String COVERAGE_ID = "wcs:CoverageId";
  public static final String RANGE = "ows:Range";
  public static final String RANGE_TYPE = "gmlcov:rangeType";

  /** Default time of expiration of layer information is 2h */
  private long layerInfoExpirationMilliseconds = 120 * 60 * 1000;

  /**
   * If true (default), double underscores (__) in layer identifiers are translated into namespace
   * separator (:) before retrieval of the layer identifier. This accommodates Geoserver which uses
   * namespaced IDs.
   */
  private boolean translateDoubleUnderscoreToNamespaceSeparator = true;

  private List<Throwable> errors = new ArrayList<>();
  private Map<String, WCSLayer> layers = Collections.synchronizedMap(new HashMap<>());
  // all identifiers, also when the layers are not there
  private Set<String> identifiers = Collections.synchronizedSet(new HashSet<>());
  private String serviceUrl;
  private Version version;
  private java.util.function.Function<URI, String> authorization;
  /*
  Using a cache for WCS responses.
  May use a more sophisticated strategy later. Should have a timeout per entry and a maintenance thread.
  See https://www.javacodegeeks.com/2013/12/extending-guava-caches-to-overflow-to-disk.html
   */
  private Map<String, String> wcsCache = new HashMap<>();

  //      FileSystemCacheBuilder.newBuilder().maximumSize(300L).softValues().build();

  private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30)).build();

  private <T> HttpResponse<T> request(URI uri, HttpResponse.BodyHandler<T> handler) throws IOException {
    for (int redirects = 0; redirects <= 5; redirects++) {
      var request = HttpRequest.newBuilder(uri).timeout(Duration.ofMinutes(5)).GET();
      String header = authorization == null ? null : authorization.apply(uri);
      if (header != null) request.header("Authorization", header);
      HttpResponse<T> response;
      try {
        response = HTTP.send(request.build(), handler);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted retrieving WCS data", e);
      }
      int status = response.statusCode();
      if (status != 301 && status != 302 && status != 303 && status != 307 && status != 308) return response;
      if (response.body() instanceof InputStream body) body.close();
      var location = response.headers().firstValue("location").orElseThrow(() -> new IOException("Missing WCS redirect location"));
      URI next = uri.resolve(location);
      if ("https".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(next.getScheme())) {
        throw new IOException("Insecure WCS redirect");
      }
      uri = next;
    }
    throw new IOException("Too many WCS redirects");
  }

  private static boolean sameOrigin(URI a, URI b) {
    return a.getScheme().equalsIgnoreCase(b.getScheme()) && a.getHost().equalsIgnoreCase(b.getHost())
        && port(a) == port(b);
  }

  private static int port(URI uri) {
    return uri.getPort() >= 0 ? uri.getPort() : "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
  }

  private InputStream openStream(URL url) throws IOException {
    var response = request(URI.create(url.toExternalForm()), HttpResponse.BodyHandlers.ofInputStream());
    if (response.statusCode() / 100 == 2) return response.body();
    response.body().close();
    throw new IOException("WCS request returned HTTP " + response.statusCode());
  }

  /**
   * Gets the expiration time for layer information in milliseconds.
   *
   * @return the expiration time in milliseconds
   */
  public long getLayerInfoExpirationMilliseconds() {
    return layerInfoExpirationMilliseconds;
  }

  /**
   * Sets the expiration time for layer information in milliseconds.
   *
   * @param milliseconds the expiration time in milliseconds
   */
  public void setLayerInfoExpirationMilliseconds(long milliseconds) {
    this.layerInfoExpirationMilliseconds = milliseconds;
  }

  /**
   * Checks if double underscores in layer identifiers should be translated to namespace separators.
   *
   * @return true if translation is enabled, false otherwise
   */
  public boolean isTranslateDoubleUnderscoreToNamespaceSeparator() {
    return translateDoubleUnderscoreToNamespaceSeparator;
  }

  /**
   * Sets whether double underscores in layer identifiers should be translated to namespace
   * separators.
   *
   * @param translate true to enable translation, false to disable
   */
  public void setTranslateDoubleUnderscoreToNamespaceSeparator(boolean translate) {
    this.translateDoubleUnderscoreToNamespaceSeparator = translate;
  }

  public boolean hasErrors() {
    return errors.size() > 0;
  }

  public Collection<WCSLayer> getLayers() {
    return layers.values();
  }

  public WCSLayer getLayer(String id) {
    return layers.get(id);
  }

  public String getServiceUrl() {
    return serviceUrl;
  }

  public Version getServiceVersion() {
    return version;
  }

  public class WCSLayer {
    public InputStream openCoverage(URL url) throws IOException {
      return openStream(url);
    }

    class Band {
      Band(org.w3c.dom.Element field) {
        this.name = field.getAttribute("name");
        for (var e : elements(field, "nilValue")) this.nodata.add(Double.parseDouble(e.getTextContent().trim()));
        var interval = first(field, "interval");
        if (interval != null) {
          var bounds = numbers(interval.getTextContent());
          if (bounds.length == 2) boundaries = NumericRange.create(bounds[0], bounds[1], false, false);
        }
      }

      String name;
      Set<Double> nodata = new HashSet<>();
      NumericRange boundaries;
    }

    // identifier from capabilities (simple, no namespace)
    private String name;
    // identifier from describeCoverage, to use for retrieval (includes namespace in
    // Geoserver)
    private String identifier;
    private String xAxis, yAxis;
    // envelope in WGS84 from capabilities
    private Envelope wgs84envelope;
    // if this is empty, we don't know from the server and we should just try,
    // signaling an error
    private Set<Projection> supportedProjections = new HashSet<>();

    // if for any reason we can't parse these, they will be set to the WSG84 from
    // the capabilities
    private Envelope originalEnvelope;
    private Projection originalProjection;
    // this takes over band info when bands are unspecified
    private Set<Double> nodata = new HashSet<>();
    // this may not be filled in despite the existence of at least one band
    private List<Band> bands = new ArrayList<>();

    // set to true when a getCoverage response has been parsed
    private boolean finished = false;
    private String message = "";
    private boolean error = false;
    private int[] gridShape;
    private long timestamp = System.currentTimeMillis();
    private boolean skipRefresh;
    private TemporalExtension temporalExtension;

    public WCSLayer(boolean skipRefresh) {
      this.skipRefresh = skipRefresh;
    }

    public String getName() {
      return name;
    }

    public String getIdentifier() {
      describeCoverage();
      return identifier == null ? name : identifier;
    }

    /**
     * Return the same as {@link #getIdentifier()} but if there are service-specific transformations
     * to adapt it for a request, perform them first.
     *
     * @return the request-ready identifier
     */
    public String getRequestIdentifier() {
      describeCoverage();
      var identifier = getIdentifier();
      return translateDoubleUnderscoreToNamespaceSeparator
          ? identifier.replaceAll("__", ":")
          : identifier;
    }

    public URL buildRetrieveUrl(
        Version version, Geometry geometry, RasterAdapter.Interpolation interpolation) {
      return WCSServiceManager.this.buildRetrieveUrl(this, version, geometry, interpolation);
    }

    public Envelope getWgs84envelope() {
      return wgs84envelope;
    }

    public Set<Projection> getSupportedProjections() {
      describeCoverage();
      return supportedProjections;
    }

    public Envelope getOriginalEnvelope() {
      describeCoverage();
      return originalEnvelope;
    }

    public Projection getOriginalProjection() {
      describeCoverage();
      return originalProjection;
    }

    public Set<Double> getNodata(int band) {
      describeCoverage();
      return bands.size() > band ? bands.get(band).nodata : nodata;
    }

    public boolean isError() {
      describeCoverage();
      return error || identifier == null;
    }

    /**
     * Retrieves and parses coverage description from the WCS service. This method is called by
     * getter methods to ensure the layer information is up-to-date.
     */
    private synchronized void describeCoverage() {
      if (finished && System.currentTimeMillis() - timestamp <= layerInfoExpirationMilliseconds) return;
      var parameter = version.getMajor() == 2 ? "coverageId" : version.getMinor() == 0 ? "coverage" : "identifiers";
      var uri = org.integratedmodelling.geospatial.adapters.CatalogueHttp.query(URI.create(serviceUrl),
          Map.of("service", "WCS", "version", version.toString(), "request", "DescribeCoverage", parameter, name));
      try (var stream = openStream(uri.toURL())) {
        var root = org.integratedmodelling.geospatial.adapters.CatalogueHttp.xml(stream);
        if (!root.getLocalName().contains("CoverageDescription")) throw new IOException("Expected a WCS coverage description");
        identifier = name;
        originalProjection = Projection.getLatLon();
        originalEnvelope = wgs84envelope;
        var nativeBounds = first(root, "Envelope");
        if (nativeBounds == null) nativeBounds = first(root, "BoundingBox");
        if (nativeBounds != null) {
          String crs = nativeBounds.getAttribute("srsName");
          if (crs.isBlank()) crs = nativeBounds.getAttribute("crs");
          if (!crs.isBlank()) originalProjection = Projection.of(crs);
          String[] axes = nativeBounds.getAttribute("axisLabels").trim().split("\\s+");
          boolean yFirst = axes.length >= 2 ? northAxis(axes[0])
              : crs.contains("urn:") && originalProjection.flipsCoordinates();
          if (axes.length >= 2) { xAxis = axes[yFirst ? 1 : 0]; yAxis = axes[yFirst ? 0 : 1]; }
          var bounds = corners(nativeBounds, originalProjection, yFirst);
          if (bounds != null) originalEnvelope = bounds;
        }
        var grid = first(root, "GridEnvelope");
        if (grid != null) {
          double[] lo = numbers(label(grid, "low")), hi = numbers(label(grid, "high"));
          gridShape = new int[] {Math.toIntExact((long)(hi[0] - lo[0]) + 1), Math.toIntExact((long)(hi[1] - lo[1]) + 1)};
        }
        supportedProjections.clear();
        supportedProjections.add(originalProjection);
        bands.clear(); nodata.clear();
        for (var field : elements(root, "field")) bands.add(new Band(field));
        for (var nulls : elements(root, "nullValues")) {
          for (var nil : elements(nulls, "singleValue")) {
            try { nodata.add(Double.parseDouble(nil.getTextContent().trim())); } catch (NumberFormatException ignored) {}
          }
        }
        error = false;
        finished = true;
        timestamp = System.currentTimeMillis();
      } catch (Exception failure) {
        error = true;
        message = "Cannot describe WCS coverage " + name + ": " + failure.getMessage();
        throw new KlabIOException(failure);
      }
    }

    @Override
    public String toString() {
      return (name == null ? "NULL NAME" : name)
          + " "
          + (originalEnvelope == null ? "NO ENVELOPE" : originalEnvelope.asShape().encode())
          + "\n   "
          + (getGeometry() == null ? "NO GEOMETRY" : getGeometry().encode());
    }

    /**
     * Build and return the geometry for the layer. If the layer comes from WCS 1.x it won't have a
     * grid shape. The envelope comes in the original projection unless that flips coordinates, in
     * which case EPSG:4326 is used.
     *
     * @return the geometry.
     */
    public Geometry getGeometry() {

      describeCoverage();
      var bounds = originalEnvelope != null ? originalEnvelope : wgs84envelope;
      if (bounds == null) throw new IllegalStateException("WCS coverage has no spatial bounds: " + name);
      var gBuilder = new GeometryBuilder();
      var builder = gBuilder.space().regular().projection(bounds.getProjection().getCode())
          .boundingBox(bounds.getMinX(), bounds.getMaxX(), bounds.getMinY(), bounds.getMaxY());
      if (gridShape != null) builder.size((long) gridShape[0], (long) gridShape[1]);

      if (this.temporalExtension != null) {
        gBuilder
            .time()
            .start(this.temporalExtension.getStart())
            .end(this.temporalExtension.getEnd())
            .extension(this.temporalExtension.getTimestamps());
      }

      return gBuilder.build();
    }

    /**
     * Returns the temporal coverage of this layer. This will return null unless the layer has EO
     * extensions, which is supported only with mosaic and NetCDF layers in geoserver.
     *
     * @return the temporal extension of this layer, or null if not available
     */
    public TemporalExtension getTemporalCoverage() {
      return this.temporalExtension;
    }

    public String getMessage() {
      return this.message;
    }
  }

  /**
   * Test method for WCSManager functionality.
   *
   * @param args command line arguments (not used)
   */
  public static void main(String[] args) {
    // Example: Get layer names from capabilities, then use describeCoverage on all layers

    // This installs the geospatial object instantiators to make the static of() work
    // in envelopes, projections etc.
    ServiceConfiguration.injectInstantiators();

    WCSServiceManager service =
        new WCSServiceManager(
            "https://integratedmodelling.org/geoserver/ows", Version.create("2.0.1"));

    //    WCSManager service =
    //        new WCSManager("https://www.geo.euskadi.eus/WCS_KARTOGRAFIA",
    // Version.create("1.0.0"));
    for (WCSLayer layer : service.getLayers()) {
      System.out.println("Found layer: " + layer.getName());
      //      // The service expects a URL like:
      //      //
      // https://www.geo.euskadi.eus/geoeuskadi/services/U11/WCS_KARTOGRAFIA/MapServer/WCSServer?SERVICE=WCS&VERSION=1.0.0&REQUEST=DescribeCoverage&COVERAGE=1
      //      layer.describeCoverage();
      //      System.out.println(layer);
    }
  }

  /**
   * Creates a new WCSManager for the specified service URL and version.
   *
   * @param serviceUrl the URL of the WCS service
   * @param version the version of the WCS service
   */
  @SuppressWarnings("unchecked")
  public WCSServiceManager(String serviceUrl, Version version) {
    this(serviceUrl, version, null);
  }

  public WCSServiceManager(String serviceUrl, Version version, Scope scope) {
    this(serviceUrl, version, scope, null);
  }

  public WCSServiceManager(String serviceUrl, Version version, Scope scope, String credentialId) {
    this(version, serviceUrl, credentialAccess(serviceUrl, scope, credentialId));
  }

  private static java.util.function.Function<URI, String> credentialAccess(String url, Scope scope, String credentialId) {
    var access = AdapterCredentials.http(URI.create(url), scope, credentialId);
    return access == null ? null : access::forDestination;
  }

  WCSServiceManager(Version version, String serviceUrl, Authorization authorization) {
    this(version, serviceUrl, authorization == null ? null
        : (java.util.function.Function<URI, String>) uri -> sameOrigin(URI.create(serviceUrl), uri) ? authorization.getAuthorization() : null);
  }

  private WCSServiceManager(Version version, String serviceUrl, java.util.function.Function<URI, String> authorization) {
    this.serviceUrl = serviceUrl;
    this.version = version;
    this.authorization = authorization;

    try {
      // Build the URL for getCapabilities request
      String url = serviceUrl + "?service=WCS&request=getCapabilities&version=" + version;

      // Make HTTP request to get capabilities
      var response = request(URI.create(url), HttpResponse.BodyHandlers.ofString());

      if (response.statusCode() / 100 == 2) {
        String content = response.body();

        // Hash the content to check if it has changed since last request
        String hash = Utils.Strings.hash(content);
        String prev = wcsCache.get /*IfPresent*/(url);
        boolean skipRefresh = (prev != null && hash.equals(prev));

        if (skipRefresh) {
          Logging.INSTANCE.info(
              "WCS catalog at " + url + " is unchanged since last read: coverage cache is valid");
        } else {
          Logging.INSTANCE.info(
              "WCS catalog at "
                  + url
                  + " has changed since last read: coverage cache expires in 12h");
        }

        Logging.INSTANCE.info("WCS catalog at " + url + " retrieved successfully");
        wcsCache.put(url.toString(), hash);

        var doc = org.integratedmodelling.geospatial.adapters.CatalogueHttp.xml(
            new java.io.ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
        if (!doc.getLocalName().toLowerCase(Locale.ROOT).contains("capabilities"))
          throw new IOException("Expected WCS capabilities");
        if (!doc.getAttribute("version").isBlank()) this.version = Version.create(doc.getAttribute("version"));
        boolean v10 = this.version.getMajor() == 1 && this.version.getMinor() == 0;
        for (var entry : elements(doc, v10 ? "CoverageOfferingBrief" : "CoverageSummary")) {
          String name = label(entry, v10 ? "name" : this.version.getMajor() == 2 ? "CoverageId" : "Identifier");
          if (name.isBlank()) continue;
          var layer = new WCSLayer(skipRefresh);
          layer.name = name;
          var bbox = first(entry, v10 ? "lonLatEnvelope" : "WGS84BoundingBox");
          if (bbox != null) layer.wgs84envelope = corners(bbox, Projection.getLatLon(), false);
          layers.put(name, layer);
          identifiers.add(name);
        }
      } else {
        String errorMessage =
            "Cannot access content at "
                + url
                + ": "
                + response.statusCode();
        Logging.INSTANCE.error(errorMessage);
        errors.add(new KlabInternalErrorException(errorMessage));
      }

    } catch (Throwable e) {
      errors.add(e);
      Logging.INSTANCE.error(
          "Error initializing WCS service at " + serviceUrl + ": " + e.getMessage(), e);
    }
  }

  public URL buildRetrieveUrl(
      WCSLayer layer,
      Version version,
      Geometry geometry,
      RasterAdapter.Interpolation interpolation) {

    var scale = GeometryRepository.INSTANCE.scale(geometry);

    var space = scale.getSpace();
    URL url = null;

    if (space.getShape().size() != 2 || !space.isRegular()) {
      throw new KlabInternalErrorException(
          "cannot retrieve  a grid dataset from WCS in a non-grid context");
    }

    var projection = space.getProjection();
    var envelope = space.getEnvelope();
    int xc = space.getShape().get(0).intValue();
    int yc = space.getShape().get(1).intValue();

    double west = envelope.getMinX();
    double east = envelope.getMaxX();
    double south = envelope.getMinY();
    double north = envelope.getMaxY();

    /*
     * jiggle by the projection's equivalent of a few meters if we're asking for a single point,
     * so WCS does not go crazy.
     */
    if (Utils.Numbers.equal(west, east) && projection instanceof ProjectionImpl projection1) {
      double delta =
          (projection1
                      .getCoordinateReferenceSystem()
                      .getCoordinateSystem()
                      .getAxis(0)
                      .getMaximumValue()
                  - projection1
                      .getCoordinateReferenceSystem()
                      .getCoordinateSystem()
                      .getAxis(0)
                      .getMinimumValue())
              / 3900000.0;
      west -= delta;
      east += delta;
    }

    if (Utils.Numbers.equal(north, south) && projection instanceof ProjectionImpl projection1) {
      double delta =
          (projection1
                      .getCoordinateReferenceSystem()
                      .getCoordinateSystem()
                      .getAxis(1)
                      .getMaximumValue()
                  - projection1
                      .getCoordinateReferenceSystem()
                      .getCoordinateSystem()
                      .getAxis(1)
                      .getMinimumValue())
              / 3900000.0;
      south -= delta;
      north += delta;
    }

    var params = new LinkedHashMap<String,String>();
    params.put("service", "WCS"); params.put("version", version.toString()); params.put("request", "GetCoverage");
    if (version.getMajor() == 2) {
      layer.describeCoverage();
      if (layer.xAxis == null || layer.yAxis == null)
        throw new IllegalArgumentException("WCS 2 coverage description has no horizontal axis labels for " + layer.name);
      var nativeBounds = envelope.transform(layer.originalProjection, true);
      params.put("coverageId", layer.getIdentifier()); params.put("format", "image/tiff");
      var uri = org.integratedmodelling.geospatial.adapters.CatalogueHttp.query(URI.create(serviceUrl), params);
      String subsets = "&subset=" + subset(layer.xAxis, nativeBounds.getMinX(), nativeBounds.getMaxX())
          + "&subset=" + subset(layer.yAxis, nativeBounds.getMinY(), nativeBounds.getMaxY());
      return Utils.URLs.newURL(uri + subsets);
    }
    if (version.getMajor() != 1) throw new IllegalArgumentException("Unsupported WCS version " + version);
    String bbox = west + "," + south + "," + east + "," + north;
    if (version.getMinor() == 0) {
      params.put("coverage", layer.getRequestIdentifier()); params.put("bbox", bbox); params.put("crs", projection.getCode());
      params.put("response_crs", projection.getCode()); params.put("width", Integer.toString(xc)); params.put("height", Integer.toString(yc));
      params.put("format", "GeoTIFF");
    } else {
      var geographic = envelope.transform(Projection.getLatLon(), true);
      params.put("identifier", layer.getRequestIdentifier());
      params.put("boundingbox", geographic.getMinX()+","+geographic.getMinY()+","+geographic.getMaxX()+","+geographic.getMaxY()
          +",urn:ogc:def:crs:OGC::CRS84");
      params.put("format", "image/tiff");
    }
    return Utils.URLs.newURL(org.integratedmodelling.geospatial.adapters.CatalogueHttp.query(URI.create(serviceUrl), params).toString());
  }

  private static String subset(String axis, double low, double high) {
    return org.integratedmodelling.geospatial.adapters.CatalogueHttp.quote(axis + "(" + low + "," + high + ")");
  }

  private static List<org.w3c.dom.Element> elements(org.w3c.dom.Element root, String tag) {
    var nodes = root.getElementsByTagNameNS("*", tag);
    var values = new ArrayList<org.w3c.dom.Element>(nodes.getLength());
    for (int i = 0; i < nodes.getLength(); i++) values.add((org.w3c.dom.Element)nodes.item(i));
    return values;
  }

  private static org.w3c.dom.Element first(org.w3c.dom.Element root, String tag) {
    return (org.w3c.dom.Element) root.getElementsByTagNameNS("*", tag).item(0);
  }

  private static String label(org.w3c.dom.Element root, String tag) {
    var node = first(root, tag);
    return node == null ? "" : node.getTextContent().trim();
  }

  private static boolean northAxis(String label) {
    String value = label.toLowerCase(Locale.ROOT);
    return value.equals("y") || value.equals("n") || value.startsWith("lat") || value.startsWith("north");
  }

  private static double[] numbers(String text) {
    return Arrays.stream(text.trim().split("[,\\s]+")).mapToDouble(Double::parseDouble).toArray();
  }

  private static Envelope corners(org.w3c.dom.Element node, Projection projection, boolean swap) {
    String lo = label(node, "lowerCorner"), hi = label(node, "upperCorner");
    if (lo.isBlank()) { lo = label(node, "LowerCorner"); hi = label(node, "UpperCorner"); }
    if (lo.isBlank()) {
      var points = elements(node, "pos");
      if (points.size() < 2) return null;
      lo = points.get(0).getTextContent(); hi = points.get(1).getTextContent();
    }
    var lower = numbers(lo); var upper = numbers(hi);
    int x = swap ? 1 : 0, y = 1 - x;
    return Envelope.of(lower[x], upper[x], lower[y], upper[y], projection);
  }

  public boolean containsIdentifier(String string) {
    return identifiers.contains(string);
  }
}
