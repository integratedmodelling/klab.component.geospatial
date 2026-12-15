package org.integratedmodelling.geospatial.adapters;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.zip.ZipInputStream;

/** An uploaded, flat archive of a legacy-numbered manifest and shapefile sidecars. */
final class FscanBundle implements AutoCloseable {
  private static final long ARCHIVE_LIMIT = 256L << 20;
  private static final long EXPANDED_LIMIT = 512L << 20;
  private static final int ENTRY_LIMIT = 161;
  private static final String MANIFEST = "manifest.json";
  private static final Pattern ENTRY = Pattern.compile("[a-z0-9][a-z0-9_.-]{0,112}\\.(shp|shx|dbf|prj|cpg)");
  private static final Pattern OPTION = Pattern.compile(
      "filesource\\.import([1-9][0-9]{0,2})\\.(name|level|label|id|source|crs|charset)");
  private final Path directory;

  record Source(Path path, String key, int level, String label, String id, String crs, String charset) {}

  private FscanBundle(Path directory) { this.directory = directory; }

  static FscanBundle open(Path file) throws IOException {
    if (!Files.isRegularFile(file) || Files.size(file) > ARCHIVE_LIMIT) {
      throw new IllegalArgumentException("Expected an FSCAN ZIP of at most 256 MiB");
    }
    var bundle = new FscanBundle(Files.createTempDirectory("klab-fscan-"));
    try {
      bundle.extract(file);
      return bundle;
    } catch (IOException | RuntimeException failure) {
      try { bundle.close(); } catch (IOException cleanup) { failure.addSuppressed(cleanup); }
      throw failure;
    }
  }

  private void extract(Path file) throws IOException {
    var buffer = new byte[32 * 1024];
    long expanded = 0;
    int count = 0;
    try (var zip = new ZipInputStream(Files.newInputStream(file))) {
      for (var entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
        String name = entry.getName().toLowerCase(Locale.ROOT);
        if (++count > ENTRY_LIMIT || entry.isDirectory() || !(MANIFEST.equals(name) || ENTRY.matcher(name).matches())) {
          throw new IllegalArgumentException("FSCAN requires a flat ZIP containing only its manifest and shapefile sidecars");
        }
        checkInterrupted();
        long entryBytes = 0;
        try (var output = Files.newOutputStream(directory.resolve(name), StandardOpenOption.CREATE_NEW)) {
          for (int length = zip.read(buffer); length >= 0; length = zip.read(buffer)) {
            expanded += length;
            entryBytes += length;
            if (expanded > EXPANDED_LIMIT || (MANIFEST.equals(name) && entryBytes > 64 * 1024)) {
              throw new IllegalArgumentException("FSCAN archive exceeds its expanded size limit");
            }
            output.write(buffer, 0, length);
          }
        }
      }
    }
  }

  static Map<String, Object> readManifest(Path file) throws IOException {
    if (!Files.isRegularFile(file) || Files.size(file) > ARCHIVE_LIMIT) {
      throw new IllegalArgumentException("Expected an FSCAN ZIP of at most 256 MiB");
    }
    try (var zip = new java.util.zip.ZipFile(file.toFile())) {
      var entry = zip.getEntry(MANIFEST);
      if (entry == null || entry.isDirectory() || entry.getSize() > 64 * 1024) {
        throw new IllegalArgumentException("Expected a root manifest.json of at most 64 KiB");
      }
      try (var stream = zip.getInputStream(entry)) {
        byte[] bytes = stream.readNBytes(64 * 1024 + 1);
        if (bytes.length > 64 * 1024) throw new IllegalArgumentException("FSCAN manifest exceeds 64 KiB");
        Map<String, Object> configuration = FeatureWriter.JSON.readValue(bytes,
            new com.fasterxml.jackson.core.type.TypeReference<>() {});
        if (configuration == null) throw new IllegalArgumentException("Expected an FSCAN manifest object");
        return configuration;
      }
    }
  }

  List<Source> sources(Map<String, ?> configuration) {
    var indexed = new TreeMap<Integer, Map<String, Object>>();
    for (var entry : configuration.entrySet()) {
      if (!entry.getKey().startsWith("filesource.")) continue;
      var match = OPTION.matcher(entry.getKey());
      if (!match.matches()) throw new IllegalArgumentException("Invalid numbered FSCAN source option");
      indexed.computeIfAbsent(Integer.parseInt(match.group(1)), ignored -> new LinkedHashMap<>())
          .put(match.group(2), entry.getValue());
    }
    if (indexed.isEmpty() || indexed.size() > 32) {
      throw new IllegalArgumentException("FSCAN requires between one and 32 shapefile sources");
    }
    var result = new ArrayList<Source>();
    Set<String> keys = new HashSet<>();
    for (var entry : indexed.entrySet()) {
      var values = entry.getValue();
      String name = text(values, "name", "").toLowerCase(Locale.ROOT);
      if (!name.endsWith(".shp") || !ENTRY.matcher(name).matches()) {
        throw new IllegalArgumentException("FSCAN source " + entry.getKey() + " needs a shapefile basename");
      }
      String stem = name.substring(0, name.length() - 4);
      for (var ext : List.of(".shp", ".shx", ".dbf")) {
        if (!Files.isRegularFile(directory.resolve(stem + ext))) {
          throw new IllegalArgumentException("Missing " + ext + " for FSCAN source " + name);
        }
      }
      String key = text(values, "source", stem.replace('.', '_'));
      if (!key.matches("[A-Za-z0-9_-]{1,63}") || !keys.add(key)) {
        throw new IllegalArgumentException("FSCAN source keys must be distinct stable identifiers");
      }
      int level = Integer.parseInt(text(values, "level", "0"));
      if (level < 0 || level > 10_000) throw new IllegalArgumentException("FSCAN source level is outside its supported range");
      String crs = text(values, "crs", "");
      if (crs.isEmpty() && !Files.isRegularFile(directory.resolve(stem + ".prj"))) {
        throw new IllegalArgumentException("FSCAN source " + name + " requires a .prj or configured CRS");
      }
      String charset = text(values, "charset", "");
      if (charset.isEmpty() && Files.isRegularFile(directory.resolve(stem + ".cpg"))) {
        try {
          var cpg = directory.resolve(stem + ".cpg");
          if (Files.size(cpg) > 256) throw new IllegalArgumentException("Invalid FSCAN character encoding sidecar");
          charset = Files.readString(cpg).strip();
          if (charset.matches("[0-9]+")) charset = "65001".equals(charset) ? "UTF-8" : "windows-" + charset;
        } catch (IOException failure) {
          throw new IllegalArgumentException("Cannot read FSCAN character encoding sidecar", failure);
        }
      }
      result.add(new Source(directory.resolve(name), key, level, text(values, "label", "name"),
          text(values, "id", ""), crs, charset));
    }
    return result;
  }

  static String text(Map<String, ?> values, String key, String fallback) {
    Object value = values.get(key);
    return value == null ? fallback : value.toString().strip();
  }

  static void checkInterrupted() throws IOException {
    if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("FSCAN indexing interrupted");
  }

  @Override
  public void close() throws IOException {
    try (var entries = Files.newDirectoryStream(directory)) {
      for (var entry : entries) Files.deleteIfExists(entry);
    }
    Files.deleteIfExists(directory);
  }
}
