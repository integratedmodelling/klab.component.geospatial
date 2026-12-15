package org.integratedmodelling.geospatial.adapters;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.integratedmodelling.klab.api.authentication.CRUDOperation;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.data.Version;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Artifact;
import org.integratedmodelling.klab.api.knowledge.KlabAsset;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.api.scope.UserScope;
import org.integratedmodelling.klab.api.services.ResourcesService;
import org.integratedmodelling.klab.api.services.resources.ResourceInfo;
import org.integratedmodelling.klab.api.services.resources.ResourceSet;
import org.integratedmodelling.klab.api.services.resources.adapters.Importer;
import org.integratedmodelling.klab.api.services.resources.impl.ResourceImpl;
import org.integratedmodelling.klab.api.services.runtime.Notification;
import org.integratedmodelling.klab.api.services.runtime.extension.KlabFunction;
import org.integratedmodelling.klab.api.services.runtime.extension.Library;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.utilities.Utils;

@Library(name = "fscan", description = "Manage FSCAN shapefile indexes")
public final class FscanImports {
  private static final Set<String> CONFIG = Set.of("database", "dataset", "credentialId", "writerCredentialId", "loopbackWithoutTls");
  private static final Object[] LOCKS = IntStream.range(0, 64).mapToObj(index -> new Object()).toArray();
  private FscanImports() {}

  @Importer(schema = "shapefiles", knowledgeClass = KlabAsset.KnowledgeClass.RESOURCE,
      description = "Import a ZIP of FSCAN shapefile sources and their manifest",
      mediaType = "application/zip", fileExtensions = {"zip"})
  public static ResourceSet importShapefiles(File archive, ResourcesService service, UserScope scope)
      throws Exception {
    return FscanImports.upload(archive, service, scope);
  }

  @Importer(schema = "index", knowledgeClass = KlabAsset.KnowledgeClass.RESOURCE,
      description = "Refresh the index of a saved FSCAN resource using its retained shapefiles",
      properties = @KlabFunction.Argument(name = "urn", type = Artifact.Type.TEXT, description = "Local FSCAN resource URN"))
  public static ResourceSet refreshIndex(Parameters<String> input, ResourcesService service, UserScope scope)
      throws Exception {
    return FscanImports.refresh(input.get("urn", String.class), service, scope);
  }

  static ResourceSet upload(File file, ResourcesService service, UserScope scope) throws Exception {
    Path root = root(service, scope);
    // Inspect the manifest to identify which catalog update must be serialized.
    var manifest = FscanBundle.readManifest(file.toPath());
    String urn = localUrn(FscanBundle.text(manifest, "urn", ""), scope);
    synchronized (lock(urn)) {
      var existing = editable(service, scope, urn);
      var candidate = descriptor(urn, existing);
      var options = candidate.getParameters();
      options.keySet().removeIf(key -> key.startsWith("filesource."));
      for (var entry : manifest.entrySet()) {
        String key = entry.getKey();
        if (CONFIG.contains(key) || key.startsWith("filesource.")) {
          if (entry.getValue() != null) options.put(key, entry.getValue());
        } else if (!"urn".equals(key)) {
          throw new IllegalArgumentException("Unknown FSCAN manifest option");
        }
      }
      if (existing != null && (!sameParameter(existing, candidate, "database")
          || !sameParameter(existing, candidate, "dataset"))) {
        throw new IllegalArgumentException("Use a new resource to change the FSCAN database or dataset");
      }
      try {
        stage(file.toPath(), candidate, scope);
        var retained = GeospatialFiles.retain(List.of(file), root).getFirst().toPath();
        options.put(FscanIndex.BUNDLE, retained.getParent().getFileName().toString());
      } catch (SQLException | IOException | IllegalArgumentException failure) {
        return indexError(failure);
      }
      return publish(service, scope, existing, candidate);
    }
  }

  static ResourceSet refresh(String resourceUrn, ResourcesService service, UserScope scope) throws Exception {
    Path root = root(service, scope);
    String urn = localUrn(resourceUrn, scope);
    synchronized (lock(urn)) {
      var existing = editable(service, scope, urn);
      if (existing == null) throw new IllegalArgumentException("FSCAN resource does not exist");
      var candidate = descriptor(urn, existing);
      String key = candidate.getParameters().get(FscanIndex.BUNDLE, "");
      if (!key.matches("[a-f0-9]{64}")) throw new IllegalArgumentException("This FSCAN resource has no retained shapefile bundle");
      try {
        stage(root.resolve(key).resolve("data.zip"), candidate, scope);
      } catch (SQLException | IOException | IllegalArgumentException failure) {
        return indexError(failure);
      }
      return publish(service, scope, existing, candidate);
    }
  }

  private static void stage(Path archive, ResourceImpl candidate, UserScope scope) throws Exception {
    FscanIndex.Index index;
    try (var bundle = FscanBundle.open(archive)) {
      index = FscanIndex.load(candidate, bundle.sources(candidate.getParameters()), scope);
    }
    candidate.getParameters().put(FscanIndex.REVISION, index.revision());
    candidate.getMetadata().put("fscan.featureCount", index.count());
    candidate.getMetadata().put("fscan.revision", index.revision());
  }

  private static ResourceSet indexError(Exception failure) {
    String detail = failure instanceof SQLException sql ? "SQL state " + sql.getSQLState() : failure.getMessage();
    return ResourceSet.empty(Notification.error("FSCAN indexing failed: " + detail));
  }

  private static ResourceSet publish(ResourcesService service, UserScope scope, Resource existing,
      ResourceImpl candidate) throws IOException {
    FscanBundle.checkInterrupted();
    var sets = service.submit(candidate, existing == null
        ? ResourcesService.SubmissionMode.ADD : ResourcesService.SubmissionMode.UPDATE, scope);
    if (sets == null || sets.isEmpty()) return ResourceSet.empty(Notification.error("Resources did not publish the FSCAN index"));
    return Utils.Resources.merge(sets.toArray(ResourceSet[]::new));
  }

  private static Resource editable(ResourcesService service, UserScope scope, String urn) {
    var info = service.info(urn, KlabAsset.KnowledgeClass.RESOURCE, ResourceInfo.class, scope);
    if (info == null) {
      if (!service.capabilities(scope).getPermissions().contains(CRUDOperation.CREATE)) {
        throw new SecurityException("Creating an FSCAN resource requires Resources create permission");
      }
      return null;
    }
    if (!info.getPermissions().contains(CRUDOperation.UPDATE)) {
      throw new SecurityException("Refreshing an FSCAN resource requires update permission");
    }
    var resource = service.retrieve(urn, Resource.class, scope);
    if (resource == null || !"fscan".equals(Version.splitVersion(resource.getAdapterType()).getFirst())) {
      throw new IllegalArgumentException("Expected an FSCAN resource in the hosting Resources catalog");
    }
    return resource;
  }

  private static ResourceImpl descriptor(String urn, Resource existing) {
    if (existing == null) {
      return (ResourceImpl) Resource.builder(urn).withAdapterType("fscan").withType(Artifact.Type.OBJECT)
          .withGeometry(Geometry.create("s2")).withResourceVersion(Version.create("1.0.0"))
          .withResourceTimestamp(System.currentTimeMillis()).build();
    }
    var candidate = Utils.Json.parseObject(Utils.Json.asString(existing), ResourceImpl.class);
    var version = existing.getVersion();
    candidate.setVersion(Version.create(version.getMajor() + "." + version.getMinor()
        + "." + Math.addExact(version.getBuild(), 1)));
    candidate.setTimestamp(System.currentTimeMillis());
    return candidate;
  }

  private static boolean sameParameter(Resource old, Resource candidate, String key) {
    return java.util.Objects.equals(old.getParameters().get(key), candidate.getParameters().get(key));
  }

  private static Path root(ResourcesService service, UserScope scope) {
    if (!(service instanceof BaseService host) || !host.isLocal() || !AdapterCredentials.authenticated(scope)) {
      throw new SecurityException("FSCAN shapefile management requires an authenticated user on the local Resources service");
    }
    return BaseService.getConfigurationSubdirectory(host.startupOptions(), "geospatial/fscan/bundles").toPath();
  }

  private static String localUrn(String text, UserScope scope) {
    if (text == null || !text.matches("local:[A-Za-z0-9._@-]+:[A-Za-z0-9._-]+:[A-Za-z0-9._-]+")) {
      throw new IllegalArgumentException("Expected an unversioned local FSCAN resource URN");
    }
    if (!Urn.of(text).getCatalog().equals(scope.getUser().getUsername())) {
      throw new SecurityException("Manage an FSCAN index as the local resource owner");
    }
    return text;
  }

  private static Object lock(String urn) {
    return LOCKS[Math.floorMod(urn.hashCode(), LOCKS.length)];
  }
}
