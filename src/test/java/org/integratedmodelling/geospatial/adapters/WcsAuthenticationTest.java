package org.integratedmodelling.geospatial.adapters;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.ArrayList;
import java.util.List;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;
import com.sun.net.httpserver.HttpServer;
import org.integratedmodelling.geospatial.adapters.wcs.WCSServiceManager;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.identities.UserIdentity;
import org.integratedmodelling.klab.api.scope.ContextScope;
import org.junit.jupiter.api.Test;

class WcsAuthenticationTest {
  @Test void publicServiceWithoutCallerReachesHttpWithoutOpeningTheCredentialVault() throws Exception {
    var requests = new AtomicInteger();
    var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/wcs", exchange -> {
      requests.incrementAndGet();
      exchange.sendResponseHeaders(503, -1);
      exchange.close();
    });
    server.start();
    try {
      var manager = new WCSServiceManager("http://127.0.0.1:" + server.getAddress().getPort() + "/wcs", Version.create("2.0.1"));
      assertEquals(1, requests.get());
      assertTrue(manager.hasErrors());
    } finally {
      server.stop(0);
    }
  }

  @Test void callerScopeIsForwardedAndAuthenticatedRequestsRecheckTheVault() {
    WCSAdapter.services.clear();
    var first = caller("first");
    var second = caller("second");
    var arguments = new ArrayList<List<?>>();
    try (var managers = mockConstruction(WCSServiceManager.class,
        (manager, construction) -> arguments.add(new ArrayList<>(construction.arguments())))) {
      var version = Version.create("2.0.1");
      var a = WCSAdapter.getService("https://public.example.test/wcs", version, first);
      assertNotSame(a, WCSAdapter.getService("https://public.example.test/wcs", version, first));
      var b = WCSAdapter.getService("https://public.example.test/wcs", version, second);
      assertNotSame(a, b);
      assertEquals(3, managers.constructed().size());
      assertSame(first, arguments.get(0).get(2));
      assertSame(second, arguments.get(2).get(2));
    } finally {
      WCSAdapter.services.clear();
    }
  }

  private static ContextScope caller(String name) {
    var scope = mock(ContextScope.class);
    var user = mock(UserIdentity.class);
    when(user.isAuthenticated()).thenReturn(true);
    when(user.getUsername()).thenReturn(name);
    when(scope.getUser()).thenReturn(user);
    return scope;
  }
}

