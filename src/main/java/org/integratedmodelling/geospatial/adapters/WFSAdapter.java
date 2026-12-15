package org.integratedmodelling.geospatial.adapters;

import java.io.IOException;
import java.net.URI;
import java.util.*;
import org.geotools.filter.text.ecql.ECQL;
import org.geotools.referencing.crs.DefaultGeographicCRS;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.data.Data;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.Observable;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.services.resources.adapters.*;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.w3c.dom.Element;

@ResourceAdapter(name = "wfs", type = Artifact.Type.OBJECT, version = Version.CURRENT, embeddable = true,
    parameters = {
      @Parameter(name = "serviceUrl", type = Artifact.Type.URL, description = "WFS endpoint"),
      @Parameter(name = "credentialId", type = Artifact.Type.TEXT, optional = true, description = "WFS credential set ID or name"),
      @Parameter(name = "typeName", type = Artifact.Type.TEXT, description = "Qualified feature type name"),
      @Parameter(name = "wfsVersion", type = Artifact.Type.TEXT, optional = true, description = "Requested WFS version"),
      @Parameter(name = "outputFormat", type = Artifact.Type.TEXT, optional = true, description = "Advertised GeoJSON or GML media type"),
      @Parameter(name = "nameAttribute", type = Artifact.Type.TEXT, optional = true, description = "Property used to name returned features"),
      @Parameter(name = "filter", type = Artifact.Type.TEXT, optional = true,
          description = "ECQL feature filter (GeoJSON requests require WFS CQL_FILTER support)"),
      @Parameter(name = "pageSize", type = Artifact.Type.NUMBER, optional = true, description = "Maximum features per WFS page")
    })
public class WFSAdapter {
  record Catalog(URI url, String version, String format, String crs, AdapterCredentials.HttpAccess access) {}

  static Catalog discover(Resource resource, Scope scope) throws Exception {
    var params = resource.getParameters();
    URI url = URI.create(params.get("serviceUrl", params.get("wfsUrl", "")));
    var access = AdapterCredentials.http(url, scope, StacAssetSelection.nonblank(params.get("credentialId", String.class)));
    var options = new LinkedHashMap<String,String>();
    options.put("service", "WFS"); options.put("request", "GetCapabilities");
    if (params.containsKey("wfsVersion")) options.put("version", params.get("wfsVersion", String.class));
    else options.put("acceptversions", "2.0.0,1.1.0,1.0.0");
    try (var input = CatalogueHttp.openAuthorized(CatalogueHttp.query(url, options), null, access)) {
      var document = CatalogueHttp.xml(input);
      if (!"WFS_Capabilities".equals(document.getLocalName())) throw new IOException("Expected WFS capabilities");
      var version = document.getAttribute("version");
      if (!Set.of("2.0.0","2.0.2","1.1.0","1.0.0").contains(version)) throw new IOException("Unsupported WFS version " + version);
      var nodes = document.getElementsByTagNameNS("*", "FeatureType");
      var names = new LinkedHashSet<String>();
      for (int i = 0; i < nodes.getLength(); i++) {
        var node = ((Element) nodes.item(i)).getElementsByTagNameNS("*", "Name").item(0);
        if (node != null) names.add(node.getTextContent().trim());
      }
      String name = params.get("typeName", String.class);
      if (!names.contains(name)) throw new IOException("Unknown WFS feature type " + name);
      // In WFS 2 the layer can restrict the formats advertised for the GetFeature operation.
      var formats = new LinkedHashSet<String>();
      var supportedCrs = new LinkedHashSet<String>();
      for (int i = 0; i < nodes.getLength(); i++) {
        var layer = (Element) nodes.item(i);
        var identifier = layer.getElementsByTagNameNS("*", "Name").item(0);
        if (identifier != null && name.equals(identifier.getTextContent().trim())) {
          for (var format : children(layer, "Format")) formats.add(format.getTextContent().trim());
          for (var label : List.of("DefaultCRS", "OtherCRS", "DefaultSRS", "OtherSRS", "SRS"))
            for (var crs : children(layer, label)) supportedCrs.add(crs.getTextContent().trim());
        }
      }
      if (formats.isEmpty()) {
        for (var operation : children(document, "Operation")) {
          if (!"GetFeature".equals(operation.getAttribute("name"))) continue;
          for (var parameter : children(operation, "Parameter")) {
            if ("outputFormat".equalsIgnoreCase(parameter.getAttribute("name")))
              for (var value : children(parameter, "Value")) formats.add(value.getTextContent().trim());
          }
        }
        for (var getFeature : children(document, "GetFeature"))
          for (var result : children(getFeature, "ResultFormat"))
            for (var node = result.getFirstChild(); node != null; node = node.getNextSibling())
              if (node instanceof Element format) formats.add(format.getLocalName());
      }
      String json = formats.stream().filter(f -> f.toLowerCase(Locale.ROOT).contains("json")).findFirst()
          .orElse(formats.isEmpty() ? "application/json" : null);
      String requested = params.get("outputFormat", String.class);
      if (requested != null && !formats.contains(requested)) throw new IOException("Unsupported WFS output format " + requested);
      String format = requested != null ? requested : json;
      if (format == null) format = formats.stream().filter(WFSAdapter::isGml).findFirst()
          .orElseThrow(() -> new IOException("No supported feature encoding for " + name));
      String crs = supportedCrs.stream().filter(s -> s.toUpperCase(Locale.ROOT).endsWith("CRS84")).findFirst()
          .orElseGet(() -> supportedCrs.stream().filter(s -> s.endsWith(":4326") || s.endsWith("/4326")).findFirst()
              .orElse(supportedCrs.isEmpty() ? (version.startsWith("1.0") ? "EPSG:4326" : "CRS:84") : null));
      return new Catalog(url, version, format, crs, access);
    }
  }

  private static boolean isGml(String format) {
    String value = format.toLowerCase(Locale.ROOT);
    return value.contains("gml") || value.contains("xml");
  }

  private static List<Element> children(Element node, String tag) {
    var list = node.getElementsByTagNameNS("*", tag);
    var result = new ArrayList<Element>(list.getLength());
    for (int i = 0; i < list.getLength(); i++) result.add((Element) list.item(i));
    return result;
  }

  @ResourceAdapter.Validator(phase = ResourceAdapter.Validator.LifecyclePhase.LocalImport)
  public Notification validate(Resource resource, Scope scope) {
    try {
      String expression = filter(resource);
      if (expression != null) ECQL.toFilter(expression);
      discover(resource, scope);
      return Notification.info("WFS feature type available", Notification.Outcome.Success);
    }
    catch (Exception failure) { return Notification.error(failure.getMessage()); }
  }

  public Notification validate(Resource resource) { return validate(resource, null); }

  private static String filter(Resource resource) {
    return StacAssetSelection.nonblank(resource.getParameters().get("filter", String.class));
  }

  @ResourceAdapter.Encoder
  public void encode(Resource resource, Data.Builder output, Geometry geometry, Observable observable, ContextScope scope)
      throws Exception {
    var service = discover(resource, scope);
    var writer = new FeatureWriter(output, observable, geometry, scope, resource.getUrn(),
        StacAssetSelection.nonblank(resource.getParameters().get("nameAttribute", String.class)));
    String type = resource.getParameters().get("typeName", String.class);
    int size = resource.getParameters().get("pageSize", 1000);
    if (size < 1 || size > 10000) throw new IllegalArgumentException("Invalid WFS page size");
    boolean modern = service.version().startsWith("2.");
    String crs = service.crs();
    String expression = filter(resource);
    var query = new LinkedHashMap<String,String>();
    query.put("service", "WFS"); query.put("request", "GetFeature"); query.put("version", service.version());
    query.put(modern ? "typeNames" : "typeName", type); query.put("srsName", crs);
    if (isGml(service.format()) || crs == null) {
      readGml(service, type, geometry, writer, size, expression);
      return;
    }
    query.put("outputFormat", service.format());
    if (expression != null) query.put("CQL_FILTER", expression);
    query.put(modern ? "count" : "maxFeatures", Integer.toString(size));
    var space = Scale.create(geometry).getSpace();
    if (space != null && space.getEnvelope() != null) {
      var bbox = Geotools.checkEnvelope(space.getEnvelope()).transform(DefaultGeographicCRS.WGS84, true);
      boolean latFirst = !service.version().startsWith("1.0") && (crs.startsWith("urn:") || crs.startsWith("http"))
          && (crs.endsWith(":4326") || crs.endsWith("/4326"));
      String coordinates = latFirst
          ? bbox.getMinY()+","+bbox.getMinX()+","+bbox.getMaxY()+","+bbox.getMaxX()
          : bbox.getMinX()+","+bbox.getMinY()+","+bbox.getMaxX()+","+bbox.getMaxY();
      query.put("bbox", coordinates + "," + crs);
    }
    URI next = CatalogueHttp.query(service.url(), query);
    var visited = new HashSet<URI>();
    var pageKeys = new HashSet<String>();
    long offset = 0;
    while (next != null) {
      if (!visited.add(next) || visited.size() > 10000) throw new IOException("WFS pagination did not terminate");
      var page = CatalogueHttp.jsonAuthorized(next, null, service.access());
      var entries = FeatureWriter.features(page);
      int count = 0;
      for (var feature : entries) { writer.write(feature, type); count++; }
      String href = page.path("next").asText("");
      for (var link : page.path("links")) if ("next".equals(link.path("rel").asText())) href = link.path("href").asText();
      if (count > 0 && !pageKeys.add(java.util.UUID.nameUUIDFromBytes(page.path("features").toString()
          .getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString()))
        throw new IOException("WFS repeated an entire feature page");
      offset += count;
      if (!href.isBlank()) next = next.resolve(href);
      else if (count == size && offset < page.path("numberMatched").asLong(Long.MAX_VALUE)) {
        query.put("startIndex", Long.toString(offset)); next = CatalogueHttp.query(service.url(), query);
      } else next = null;
    }
  }

  private static void readGml(Catalog service, String type, Geometry geometry, FeatureWriter writer,
      int pageSize, String expression)
      throws Exception {
    var capabilities = CatalogueHttp.query(service.url(), Map.of("service", "WFS", "request", "GetCapabilities",
        "version", service.version())).toURL();
    var factory = new org.geotools.data.wfs.WFSDataStoreFactory() {
      @Override public org.geotools.http.HTTPClient getHttpClient(Map<String, ?> parameters) throws IOException {
        return service.access() == null ? super.getHttpClient(parameters) : new WfsHttpClient(service.access());
      }
    };
    var parameters = new HashMap<String,java.io.Serializable>();
    parameters.put(org.geotools.data.wfs.WFSDataStoreFactory.URL.key, capabilities);
    parameters.put(org.geotools.data.wfs.WFSDataStoreFactory.TIMEOUT.key, 15000);
    if (isGml(service.format())) parameters.put(org.geotools.data.wfs.WFSDataStoreFactory.OUTPUTFORMAT.key, service.format());
    var store = factory.createDataStore(parameters);
    if (store == null) throw new IOException("Cannot open WFS at " + service.url());
    try {
      org.geotools.api.feature.type.Name selected = null;
      var client = store.getWfsClient();
      for (var remote : client.getRemoteTypeNames()) {
        String qualified = remote.getPrefix().isBlank() ? remote.getLocalPart() : remote.getPrefix() + ":" + remote.getLocalPart();
        if (qualified.equals(type)) {
          selected = new org.geotools.feature.NameImpl(remote.getNamespaceURI(), client.getConfig().localTypeName(remote));
          break;
        }
      }
      if (selected == null) throw new IOException("Missing WFS schema for " + type);
      var source = store.getFeatureSource(selected);
      var schema = source.getSchema();
      var location = schema.getGeometryDescriptor();
      if (location == null || location.getCoordinateReferenceSystem() == null) throw new IOException("Missing WFS geometry CRS");
      var query = new org.geotools.api.data.Query(schema.getTypeName());
      var filter = expression == null ? org.geotools.api.filter.Filter.INCLUDE : ECQL.toFilter(expression);
      var space = geometry == null ? null : Scale.create(geometry).getSpace();
      if (space != null && space.getEnvelope() != null) {
        var bounds = Geotools.checkEnvelope(space.getEnvelope()).transform(location.getCoordinateReferenceSystem(), true);
        var filters = org.geotools.factory.CommonFactoryFinder.getFilterFactory();
        filter = filters.and(filter, filters.bbox(filters.property(location.getLocalName()), bounds));
      }
      query.setFilter(filter);
      var toGeoJson = org.geotools.referencing.CRS.findMathTransform(
          location.getCoordinateReferenceSystem(), DefaultGeographicCRS.WGS84, true);
      query.setMaxFeatures(pageSize);
      var pageStarts = new HashSet<String>();
      for (int offset = 0; ; offset += pageSize) {
        query.setStartIndex(offset);
        int count = 0;
        try (var features = source.getFeatures(query).features()) {
          while (features.hasNext()) {
            var feature = features.next();
            if (++count == 1 && (!pageStarts.add(feature.getID()) || pageStarts.size() > 10000))
              throw new IOException("WFS GML pagination did not advance");
            var properties = new LinkedHashMap<String,Object>();
            for (var attribute : feature.getProperties()) {
              if (!(attribute instanceof org.geotools.api.feature.GeometryAttribute))
                properties.put(attribute.getName().getLocalPart(), attribute.getValue());
            }
            var nativeShape = (org.locationtech.jts.geom.Geometry) feature.getDefaultGeometry();
            if (nativeShape != null) writer.write(org.geotools.geometry.jts.JTS.transform(nativeShape, toGeoJson),
                properties, type, feature.getID());
          }
        }
        if (count < pageSize) return;
      }
    } finally { store.dispose(); }
  }
}
