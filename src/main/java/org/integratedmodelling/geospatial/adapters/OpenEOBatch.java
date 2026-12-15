package org.integratedmodelling.geospatial.adapters;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.Resource;
import org.integratedmodelling.klab.api.knowledge.Urn;
import org.integratedmodelling.klab.services.base.BaseService;
import org.integratedmodelling.klab.services.scopes.ServiceUserScope;

/** Service-local journal for the two non-idempotent phases of an openEO batch request. */
final class OpenEOBatch {
  private enum Phase { CREATING, CREATED, STARTING, SUBMITTED, FINISHED, CANCELLED, FAILED }

  private record Ticket(String title, String jobId, Phase phase) {
    Ticket phase(Phase next) { return new Ticket(title, jobId, next); }
  }

  private final OpenEOClient client;
  private final Path directory;
  private final Path journal;
  private final Path lockFile;
  private final String resultAsset;

  OpenEOBatch(OpenEOClient client, Resource resource, Urn urn, Geometry geometry, JsonNode request) throws IOException {
    this.client = client;
    if (!(client.scope instanceof ServiceUserScope caller) || !(caller.getService() instanceof BaseService owner)
        || !AdapterCredentials.authenticated(caller)) {
      throw new SecurityException("openEO batch execution requires an authenticated Resources service caller");
    }
    directory = BaseService.getConfigurationSubdirectory(owner.startupOptions(), "openeo/jobs").toPath();
    resultAsset = OpenEOProcess.option(resource, "resultAsset");
    String runId = urn.getParameters().getOrDefault("batchRunId", resource.getParameters().get("batchRunId", ""));
    var identity = FeatureWriter.JSON.createArrayNode().add(caller.authenticatedIssuer()).add(caller.getUser().getUsername())
        .add(client.backend.toString()).add(client.credentialId)
        .add(Urn.removeParameters(resource.getUrn())).add(Objects.toString(resource.getVersion(), ""))
        .add(geometry.encode()).add(runId).add(OpenEOProcess.canonical(request));
    String key = OpenEOProcess.digest(identity);
    journal = directory.resolve(key + ".json");
    lockFile = directory.resolve(key + ".lock");
  }

  static void requireCapabilities(OpenEOClient client) throws IOException {
    client.require("POST", "/jobs");
    client.require("GET", "/jobs/{job_id}");
    client.require("POST", "/jobs/{job_id}/results");
    client.require("GET", "/jobs/{job_id}/results");
  }

  OpenEOClient.Response result(ObjectNode request) throws IOException {
    try (var channel = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
         var lock = channel.tryLock()) {
      if (lock == null) throw new IOException("An invocation is already following this openEO job");
      client.checkActive();
      var ticket = read();
      if (ticket == null) {
        client.validate((ObjectNode) request.get("process"));
        ticket = new Ticket("k.LAB " + UUID.randomUUID(), null, Phase.CREATING);
        write(ticket);
        var creation = request.deepCopy().put("title", ticket.title());
        try (var response = client.api("POST", client.backend.resolve("jobs"), creation)) {
          response.expect(201);
          ticket = new Ticket(ticket.title(), jobId(response), Phase.CREATED);
          write(ticket);
        }
      } else if (ticket.phase() == Phase.CREATING) {
        ticket = reconcile(ticket);
        write(ticket);
      }

      URI job = client.backend.resolve("jobs/" + checkedId(ticket.jobId()));
      URI results = URI.create(job + "/results");
      try {
        ticket = await(ticket, job, results);
      } catch (IOException failure) {
        if (client.cancelled()) cancel(ticket, results, failure);
        throw failure;
      }
      URI asset;
      try (var response = client.api("GET", results, null)) {
        response.expect(200);
        asset = select(results, response.json());
      }
      return client.asset(asset);
    } catch (OverlappingFileLockException busy) {
      throw new IOException("An invocation is already following this openEO job");
    }
  }

  private Ticket await(Ticket ticket, URI job, URI results) throws IOException {
    if (ticket.phase() == Phase.CANCELLED || ticket.phase() == Phase.FAILED) {
      throw new IOException("The openEO batch job is terminal; use a new batchRunId after inspecting the backend job");
    }
    long delay = 200;
    while (true) {
      client.checkActive();
      String status;
      try (var response = client.api("GET", job, null)) {
        response.expect(200);
        status = response.json().path("status").asText();
      }
      switch (status) {
        case "finished" -> {
          if (ticket.phase() != Phase.FINISHED) write(ticket.phase(Phase.FINISHED));
          return ticket.phase(Phase.FINISHED);
        }
        case "error", "canceled" -> {
          write(ticket.phase(status.equals("error") ? Phase.FAILED : Phase.CANCELLED));
          throw new IOException("openEO batch job " + ticket.jobId() + " ended with status " + status);
        }
        case "created" -> {
          if (ticket.phase() == Phase.CREATED) {
            write(ticket.phase(Phase.STARTING));
            try (var response = client.api("POST", results, null)) {
              response.expect(202);
              ticket = ticket.phase(Phase.SUBMITTED);
              write(ticket);
            }
          } else if (ticket.phase() == Phase.FINISHED) {
            throw new IOException("Previously finished openEO job no longer has results");
          }
          // STARTING is ambiguous after disconnect. Poll status without restarting possibly billed work.
        }
        case "queued", "running" -> {
          if (ticket.phase() != Phase.SUBMITTED) {
            ticket = ticket.phase(Phase.SUBMITTED);
            write(ticket);
          }
        }
        default -> throw new IOException("Unknown openEO job status");
      }
      try { Thread.sleep(delay); }
      catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("openEO follower was interrupted; the batch job can be resumed");
      }
      delay = Math.min(3000, delay * 2);
    }
  }

  private void cancel(Ticket ticket, URI results, IOException original) {
    if (!client.supports("DELETE", "/jobs/{job_id}/results")) return;
    boolean interrupted = Thread.interrupted();
    try (var response = client.cancel(results)) {
      response.expect(204);
      write(ticket.phase(Phase.CANCELLED));
    } catch (IOException failure) {
      original.addSuppressed(failure);
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  private Ticket reconcile(Ticket ticket) throws IOException {
    if (!client.supports("GET", "/jobs")) {
      throw new IOException("Previous openEO job creation is uncertain and the backend does not advertise job listing");
    }
    var matches = new java.util.LinkedHashSet<String>();
    var visited = new java.util.HashSet<URI>();
    URI next = client.backend.resolve("jobs");
    while (next != null) {
      if (!visited.add(next) || visited.size() > 100) throw new IOException("openEO job listing exceeds the reconciliation budget");
      JsonNode page;
      try (var response = client.api("GET", next, null)) {
        response.expect(200);
        page = response.json();
      }
      for (JsonNode candidate : page.path("jobs")) {
        if (ticket.title().equals(candidate.path("title").asText())) matches.add(checkedId(candidate.path("id").asText()));
      }
      URI previous = next;
      next = null;
      for (JsonNode link : page.path("links")) {
        if ("next".equals(link.path("rel").asText())) {
          String href = link.path("href").asText();
          // URI.resolve otherwise drops the final path component for a query-only reference.
          next = href.startsWith("?")
              ? URI.create(previous.toASCIIString().split("\\?", 2)[0] + href)
              : previous.resolve(href);
          break;
        }
      }
    }
    if (matches.size() != 1) {
      throw new IOException("Previous openEO job creation is uncertain; inspect backend jobs titled " + ticket.title());
    }
    return new Ticket(ticket.title(), matches.getFirst(), Phase.CREATED);
  }

  private static String jobId(OpenEOClient.Response response) throws IOException {
    String id = response.header("OpenEO-Identifier");
    if (id == null) throw new IOException("openEO job creation returned no OpenEO-Identifier");
    return checkedId(id);
  }

  private static String checkedId(String id) throws IOException {
    if (id == null || !id.matches("[A-Za-z0-9_.~-]{1,256}") || id.equals(".") || id.equals("..")) {
      throw new IOException("Invalid openEO job identifier");
    }
    return id;
  }

  private URI select(URI results, JsonNode document) throws IOException {
    var assets = new ArrayList<URI>();
    for (var entry : document.path("assets").properties()) {
      String href = entry.getValue().path("href").asText();
      if (href.isBlank() || (resultAsset != null && !resultAsset.equals(entry.getKey()))) continue;
      URI uri = results.resolve(href);
      String type = entry.getValue().path("type").asText("").toLowerCase(Locale.ROOT);
      String path = Objects.toString(uri.getPath(), "").toLowerCase(Locale.ROOT);
      if (type.contains("tiff") || path.endsWith(".tif") || path.endsWith(".tiff") || resultAsset != null) {
        assets.add(uri);
      }
    }
    if (assets.size() != 1) throw new IOException("Select exactly one openEO GeoTIFF result asset using resultAsset");
    return assets.getFirst();
  }

  private Ticket read() throws IOException {
    if (!Files.exists(journal)) return null;
    try (var input = Files.newInputStream(journal)) {
      var node = FeatureWriter.JSON.readTree(input.readNBytes(4097));
      if (node == null || node.path("version").asInt() != 1) throw new IOException("Unsupported openEO job journal version");
      String title = node.path("title").asText();
      if (!title.matches("k\\.LAB [0-9a-f-]{36}")) throw new IOException("Invalid openEO job journal title");
      var phase = Phase.valueOf(node.path("phase").asText());
      String id = phase == Phase.CREATING ? null : checkedId(node.path("jobId").asText());
      return new Ticket(title, id, phase);
    } catch (IllegalArgumentException corrupt) {
      throw new IOException("Malformed openEO job journal");
    }
  }

  private void write(Ticket ticket) throws IOException {
    var node = FeatureWriter.JSON.createObjectNode().put("version", 1).put("title", ticket.title())
        .put("phase", ticket.phase().name()).put("jobId", ticket.jobId());
    var pending = Files.createTempFile(directory, "job-", ".pending");
    try {
      try (var channel = FileChannel.open(pending, StandardOpenOption.WRITE)) {
        var content = ByteBuffer.wrap(FeatureWriter.JSON.writeValueAsBytes(node));
        while (content.hasRemaining()) channel.write(content);
        channel.force(true);
      }
      Files.move(pending, journal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally { Files.deleteIfExists(pending); }
  }
}
