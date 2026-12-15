package org.integratedmodelling.geospatial.adapters;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.integratedmodelling.common.authentication.Authentication;
import org.integratedmodelling.common.authentication.CredentialVault;
import org.integratedmodelling.klab.api.authentication.ExternalAuthenticationCredentials;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.api.scope.UserScope;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.services.scopes.ServiceUserScope;

/** Resolves credentials inside the executing service using the original caller's grants. */
public final class AdapterCredentials {
  private AdapterCredentials() {}

  public static boolean authenticated(Scope scope) {
    return scope instanceof UserScope user && user.getUser() != null
        && user.getUser().isAuthenticated() && !user.getUser().isAnonymous();
  }

  public static ExternalAuthenticationCredentials resolve(URI destination, Scope scope, String id) {
    if (id != null && id.isBlank()) id = null;
    if (!authenticated(scope)) {
      if (id != null) throw new SecurityException("An authenticated caller is required for a credential reference");
      return null;
    }
    String endpoint = withoutQuery(destination);
    if (!CredentialVault.matchesEndpoint(endpoint, endpoint)) {
      if (id != null) throw new SecurityException("Credential destination is not a valid vault endpoint");
      return null;
    }
    if (scope instanceof ServiceUserScope server && server.getService() instanceof BaseService owner) {
      return id == null ? null : owner.credentialVault().resolveNamed(id, endpoint, scope);
    }
    if (id != null) throw new SecurityException("A credential reference requires the executing service's vault");
    // Embedded clients can use their own encrypted, per-principal vault.
    return Authentication.INSTANCE.getCredentials(endpoint, scope);
  }

  public static boolean matches(String endpoint, URI destination) {
    return CredentialVault.matchesEndpoint(endpoint, withoutQuery(destination));
  }

  private static String withoutQuery(URI destination) {
    String text = destination.toASCIIString();
    int query = text.indexOf('?');
    int fragment = text.indexOf('#');
    if (query >= 0) return text.substring(0, query);
    return fragment < 0 ? text : text.substring(0, fragment);
  }

  public record HttpAccess(String endpoint, String header) {
    public String forDestination(URI uri) { return matches(endpoint, uri) ? header : null; }
    @Override public String toString() { return "HTTP credential for " + endpoint; }
  }

  public static HttpAccess http(URI destination, Scope scope, String id) {
    var credentials = resolve(destination, scope, id);
    return credentials == null ? null : http(credentials);
  }

  static HttpAccess http(ExternalAuthenticationCredentials credentials) {
    var parameters = credentials.getParameters();
    String header = switch (credentials.getScheme()) {
      case "basic" -> "Basic " + Base64.getEncoder().encodeToString(
          (required(parameters.get("username")) + ":" + required(parameters.get("password"))).getBytes(StandardCharsets.UTF_8));
      case "key", "bearer" -> "Bearer " + required(parameters.getOrDefault("token", parameters.get("key")));
      default -> throw new IllegalArgumentException("Unsupported credential mechanism for HTTP: " + credentials.getScheme());
    };
    if (header.indexOf('\r') >= 0 || header.indexOf('\n') >= 0) {
      throw new IllegalArgumentException("Invalid HTTP credential parameters");
    }
    return new HttpAccess(credentials.getEndpoint(), header);
  }

  private static String required(String value) {
    if (value == null || value.isBlank()) throw new IllegalArgumentException("Invalid HTTP credential parameters");
    return value;
  }
}
