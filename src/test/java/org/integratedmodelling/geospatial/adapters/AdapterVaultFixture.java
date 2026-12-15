package org.integratedmodelling.geospatial.adapters;

import static org.mockito.Mockito.*;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.integratedmodelling.common.authentication.CredentialVault;
import org.integratedmodelling.klab.api.authentication.ExternalAuthenticationCredentials;
import org.integratedmodelling.klab.api.authentication.ResourcePrivileges;
import org.integratedmodelling.klab.api.identities.UserIdentity;
import org.integratedmodelling.klab.api.scope.Scope;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.services.scopes.ServiceContextScope;

final class AdapterVaultFixture {
  final Scope administrator = mock(Scope.class);
  final CredentialVault vault;
  final BaseService host;

  AdapterVaultFixture(Path root, BaseService host) {
    this.host = host;
    vault = new CredentialVault(root, root.resolve("key"), scope -> scope == administrator);
    when(host.credentialVault()).thenReturn(vault);
  }

  String save(String uri, String name, String scheme, Map<String, String> fields) {
    var credential = new ExternalAuthenticationCredentials();
    credential.setName(name);
    credential.setScheme(scheme);
    credential.setParameters(fields);
    credential.setPrivileges(ResourcePrivileges.create("reader"));
    return vault.save(uri, credential, administrator).key();
  }

  ServiceContextScope caller(String name) {
    var scope = mock(ServiceContextScope.class);
    var identity = mock(UserIdentity.class);
    when(scope.getService()).thenReturn(host);
    when(scope.getUser()).thenReturn(identity);
    when(identity.getUsername()).thenReturn(name);
    when(identity.isAuthenticated()).thenReturn(true);
    when(identity.getGroups()).thenReturn(List.of());
    return scope;
  }
}
