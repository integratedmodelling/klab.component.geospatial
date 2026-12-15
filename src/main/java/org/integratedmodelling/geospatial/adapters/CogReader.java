package org.integratedmodelling.geospatial.adapters;

import java.awt.Rectangle;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import javax.imageio.stream.ImageInputStreamImpl;
import org.geotools.coverage.grid.GridCoverage2D;
import org.geotools.coverage.grid.GridEnvelope2D;
import org.geotools.coverage.grid.GridGeometry2D;
import org.geotools.coverage.grid.io.AbstractGridFormat;
import org.geotools.gce.geotiff.GeoTiffReader;
import org.geotools.api.parameter.GeneralParameterValue;
import org.integratedmodelling.geospatial.adapters.raster.RasterEncoder;
import org.integratedmodelling.geospatial.utils.Geotools;
import org.integratedmodelling.klab.api.geometry.Geometry;
import org.integratedmodelling.klab.api.knowledge.observation.scale.Scale;

/** Reads GeoTIFF windows using a per-read, bounded HTTP range stream. */
final class CogReader {
  private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build();
  private static final int BLOCK_SIZE = 64 * 1024;
  private static final int CACHE_BLOCKS = 64;
  private static final long BYTE_LIMIT = 256L * 1024 * 1024;
  private static final Pattern RANGE = Pattern.compile("bytes (\\d+)-(\\d+)/(\\d+)");

  private CogReader() {}

  static void inspect(URI uri, StacAccess access) throws IOException {
    try (var stream = new RangeStream(uri, access)) {
      var reader = new GeoTiffReader(stream);
      reader.dispose();
    }
  }

  static void read(URI uri, Geometry geometry, StacAccess access, Consumer<GridCoverage2D> use) throws Exception {
    try (var stream = new RangeStream(uri, access)) {
      var reader = new GeoTiffReader(stream);
      try {
        var space = Scale.create(geometry).getSpace();
        var bounds = Geotools.checkEnvelope(space.getEnvelope()).transform(reader.getCoordinateReferenceSystem(), true);
        var source = reader.getOriginalEnvelope();
        if (!bounds.intersects(new org.locationtech.jts.geom.Envelope(
            source.getMinimum(0), source.getMaximum(0), source.getMinimum(1), source.getMaximum(1)))) return;
        var shape = geometry.dimension(Geometry.Dimension.Type.SPACE).getShape();
        int width = Math.toIntExact(shape.get(0));
        int height = Math.toIntExact(shape.get(1));
        var grid = new GridGeometry2D(new GridEnvelope2D(new Rectangle(width, height)), bounds);
        var request = AbstractGridFormat.READ_GRIDGEOMETRY2D.createValue();
        request.setValue(grid);
        var coverage = reader.read(new GeneralParameterValue[]{request});
        if (coverage == null) throw new IOException("COG reader returned no coverage for the requested window");
        try { use.accept(coverage); } finally { RasterEncoder.dispose(coverage); }
      } finally {
        reader.dispose();
      }
    }
  }

  private static final class RangeStream extends ImageInputStreamImpl {
    private final URI uri;
    private final StacAccess access;
    private final LinkedHashMap<Long, byte[]> blocks = new LinkedHashMap<>(16, 0.75f, true);
    private long size = -1;
    private long transferred;
    private String etag;
    private String modified;
    private boolean closed;

    RangeStream(URI uri, StacAccess access) {
      this.uri = uri;
      this.access = access;
    }

    @Override public long length() { return size; }

    @Override
    public void close() throws IOException {
      // Disposing the GeoTools image can close the stream before its owner exits.
      if (closed) return;
      closed = true;
      blocks.clear();
      super.close();
    }

    @Override
    public int read() throws IOException {
      checkClosed();
      bitOffset = 0;
      var data = block();
      return data == null ? -1 : data[(int) (streamPos++ % BLOCK_SIZE)] & 0xff;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
      checkClosed();
      Objects.checkFromIndexSize(offset, length, buffer.length);
      bitOffset = 0;
      if (length == 0) return 0;
      var data = block();
      if (data == null) return -1;
      int from = (int) (streamPos % BLOCK_SIZE);
      int count = Math.min(length, data.length - from);
      System.arraycopy(data, from, buffer, offset, count);
      streamPos += count;
      return count;
    }

    private byte[] block() throws IOException {
      if (size >= 0 && streamPos >= size) return null;
      long start = streamPos - streamPos % BLOCK_SIZE;
      byte[] bytes = blocks.get(start);
      if (bytes != null) return bytes;
      long end = start + BLOCK_SIZE - 1;
      if (size >= 0) end = Math.min(end, size - 1);
      if (end - start + 1 > BYTE_LIMIT - transferred) throw new IOException("COG range byte budget exceeded");
      var headers = new LinkedHashMap<>(Map.of("Range", "bytes=" + start + "-" + end, "Accept-Encoding", "identity"));
      if (etag != null) headers.put("If-Match", etag);
      else if (modified != null) headers.put("If-Unmodified-Since", modified);
      var target = access.request(uri, headers, false);
      var request = HttpRequest.newBuilder(target.uri()).timeout(Duration.ofSeconds(30));
      target.headers().forEach(request::header);
      try {
        var reply = CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
        try (var body = reply.body()) {
          if (reply.statusCode() != 206) throw new IOException("COG endpoint must return HTTP 206 for byte ranges");
          var range = RANGE.matcher(reply.headers().firstValue("Content-Range").orElse(""));
          if (!range.matches()) throw new IOException("Invalid COG Content-Range");
          long total = Long.parseLong(range.group(3));
          if (Long.parseLong(range.group(1)) != start || start >= total
              || Long.parseLong(range.group(2)) != Math.min(end, total - 1) || size >= 0 && size != total) {
            throw new IOException("Unexpected COG Content-Range");
          }
          int expected = (int) (Math.min(end, total - 1) - start + 1);
          bytes = body.readNBytes(expected + 1);
          if (bytes.length != expected) throw new IOException("Incomplete or oversized COG range response");
          var responseTag = reply.headers().firstValue("ETag").filter(tag -> !tag.startsWith("W/")).orElse(null);
          var responseModified = reply.headers().firstValue("Last-Modified").orElse(null);
          if ((etag != null && !etag.equals(responseTag))
              || (etag == null && modified != null && !modified.equals(responseModified))) {
            throw new IOException("COG object changed during the read");
          }
          size = total;
          etag = responseTag;
          modified = responseModified;
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException("COG range request interrupted");
      }
      transferred += bytes.length;
      if (blocks.size() == CACHE_BLOCKS) blocks.pollFirstEntry();
      blocks.put(start, bytes);
      return bytes;
    }
  }
}
