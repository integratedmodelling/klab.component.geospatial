package org.integratedmodelling.geospatial.adapters.wcs;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.integratedmodelling.common.authentication.Authorization;
import org.integratedmodelling.klab.api.data.Version;
import org.junit.jupiter.api.Test;

class WcsTransportTest {
  @Test void catalogAndPixelsUseCallerAuthorizationOnlyAtTheConfiguredOrigin() throws Exception {
    var upstream = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var mirror = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    var captured = Collections.synchronizedList(new ArrayList<String>());
    var externalHeader = new AtomicReference<>("request pending");
    mirror.createContext("/pixels", exchange -> {
      externalHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
      exchange.sendResponseHeaders(200, 1);
      exchange.getResponseBody().write(42);
      exchange.close();
    });
    upstream.createContext("/wcs", exchange -> {
      captured.add(exchange.getRequestHeaders().getFirst("Authorization"));
      if (exchange.getRequestURI().getQuery().contains("GetCoverage")) {
        exchange.getResponseHeaders().set("Location", "http://127.0.0.1:" + mirror.getAddress().getPort() + "/pixels");
        exchange.sendResponseHeaders(302, -1);
      } else {
        exchange.sendResponseHeaders(503, -1);
      }
      exchange.close();
    });
    upstream.start();
    mirror.start();
    try {
      String url = "http://127.0.0.1:" + upstream.getAddress().getPort() + "/wcs";
      var auth = mock(Authorization.class);
      when(auth.getAuthorization()).thenReturn("Bearer fixture");
      var manager = new WCSServiceManager(Version.create("2.0.1"), url, auth);
      try (var pixels = manager.new WCSLayer(true).openCoverage(URI.create(url + "?request=GetCoverage").toURL())) {
        assertEquals(42, pixels.read());
      }
      assertEquals(List.of("Bearer fixture", "Bearer fixture"), captured);
      assertNull(externalHeader.get());
    } finally { upstream.stop(0); mirror.stop(0); }
  }
}
