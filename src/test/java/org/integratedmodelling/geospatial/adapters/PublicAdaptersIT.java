package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Map;
import org.integratedmodelling.common.data.BaseDataImpl;
import org.integratedmodelling.common.data.SerializingDataBuilder;
import org.integratedmodelling.klab.api.data.*;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.*;
import org.integratedmodelling.klab.api.services.resources.impl.ResourceImpl;
import org.integratedmodelling.klab.configuration.ServiceConfiguration;
import org.integratedmodelling.klab.runtime.storage.NumericResourceBuffer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Explicitly selected network checks. The regular regression suite uses local service fixtures. */
class PublicAdaptersIT {
  @BeforeAll static void configure() { ServiceConfiguration.injectInstantiators(); }

  static Observable individual() {
    var observable = mock(Observable.class);
    when(observable.getSemantics()).thenReturn(mock(Concept.class));
    when(observable.getUrn()).thenReturn("geography:Feature");
    return observable;
  }

  @Test void mapServerNativeProjectedCoverageEmitsTwelveNumericCells() throws Exception {
    var r = new ResourceImpl();
    r.setUrn("local:qualification:wcs:ndvi");
    r.getParameters().putAll(Map.of("serviceUrl", "https://demo.mapserver.org/cgi-bin/wcs",
        "wcsIdentifier", "ndvi", "wcsVersion", "2.0.1"));
    var grid = Geometry.create("S2(4,3){bbox=[500207 502207 5000395 5001895],proj=EPSG:26915}");
    var wire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
    new WCSAdapter().encode(r, Urn.of(r.getUrn()), (Storage.DoubleScanner) wire, grid, null, null);
    var result = (BaseDataImpl) new SerializingDataBuilder("ndvi", individual(), null, grid, null).build(wire::finish);
    var values = result.asInstance().getDoubleData();
    assertEquals(12, values.size());
    // Independent decoding of this native MapServer window returns twelve valid zero samples.
    assertEquals(java.util.Collections.nCopies(12, 0.0), values);
  }

  @ParameterizedTest @ValueSource(strings = {"application/json; subtype=geojson", "application/gml+xml; version=3.2"})
  void mapServerContinentsOverAnInteriorEuropeanBox(String format) throws Exception {
    var r = new ResourceImpl();
    r.setUrn("local:qualification:wfs:continents");
    r.getParameters().putAll(Map.of("serviceUrl", "https://demo.mapserver.org/cgi-bin/wfs",
        "typeName", "ms:continents", "outputFormat", format, "pageSize", 25));
    var extent = Geometry.create("s2(1){bbox=[8 10 48 50],proj=EPSG:4326}");
    var target = individual();
    var output = new SerializingDataBuilder("continents", target, null, extent, null);
    new WFSAdapter().encode(r, output, extent, target, null);
    var features = output.build().children();
    assertFalse(features.isEmpty());
    assertTrue(features.stream().allMatch(f -> f.metadata().get("im:source-feature-id") != null));
  }

  @Test void earthSearchReturnsDatedSentinelItemsAndIdentifiesReflectanceAssets() throws Exception {
    var query = Geometry.create("T0(1){ttype=PHYSICAL,tstart=1717200000000,tend=1718409600000}"
        + "s2(1){bbox=[-2.01 -2 43 43.01],proj=EPSG:4326}");
    var catalog = new StacCatalog("https://earth-search.aws.element84.com/v1/collections/sentinel-2-l2a", query);
    assertEquals(Artifact.Type.NUMBER, catalog.type("red"));
    var items = catalog.items();
    assertFalse(items.isEmpty());
    for (var item : items) {
      assertTrue(item.start().toEpochMilli() >= 1717200000000L && item.end().toEpochMilli() < 1718409600000L);
      assertEquals(Artifact.Type.NUMBER, item.asset("red").type());
    }
    var sample = items.stream().filter(item -> item.asset("red").uri().getScheme().equals("https")).findFirst().orElseThrow();
    var grid = Geometry.create("S2(2,2){bbox=[-2.006 -2.005 43.005 43.006],proj=EPSG:4326}");
    var r = new ResourceImpl();
    r.setUrn("local:qualification:stac:reflectance");
    r.getParameters().putAll(Map.of("collection", sample.base().toString(), "asset", "red"));
    var wire = NumericResourceBuffer.create(grid, Data.FillCurve.D2_XY, Storage.DoubleScanner.class);
    new StacAdapter().encode(r, Urn.of(r.getUrn()), (Storage.DoubleScanner) wire, grid, null, null);
    var result = (BaseDataImpl) new SerializingDataBuilder("red", individual(), null, grid, null).build(wire::finish);
    assertTrue(result.asInstance().getDoubleData().stream().anyMatch(v -> Double.isFinite(v) && v > 0),
        result.asInstance().getDoubleData()::toString);
  }
}
