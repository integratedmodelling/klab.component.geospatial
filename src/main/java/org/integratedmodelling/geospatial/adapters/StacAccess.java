package org.integratedmodelling.geospatial.adapters;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.integratedmodelling.klab.api.collections.Parameters;
import org.integratedmodelling.klab.api.scope.Scope;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.signer.AwsS3V4Signer;
import software.amazon.awssdk.auth.signer.params.AwsS3V4SignerParams;
import software.amazon.awssdk.http.SdkHttpFullRequest;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.regions.Region;

/** Transport settings belong to a resource, while authorization belongs to an invocation. */
record StacAccess(Scope scope, URI origin, String credentialId, String s3CredentialId, URI gateway, String region) {
  private static final Pattern AWS_REGION = Pattern.compile("(?:^|\\.)s3[.-]([a-z0-9-]+)\\.amazonaws\\.com$");

  record Request(URI uri, Map<String, String> headers) {
    @Override public String toString() { return "Request to " + uri.getHost(); }
  }

  static StacAccess create(Scope scope, URI origin, Parameters<String> parameters) {
    String endpoint = option(parameters, "s3Endpoint");
    if (endpoint == null) endpoint = option(parameters, "s3EndpointUrl");
    URI gateway = endpoint == null ? null : URI.create(endpoint);
    if (gateway != null && (!CatalogueHttp.isHttp(gateway) || gateway.getRawQuery() != null
        || gateway.getRawFragment() != null || !AdapterCredentials.matches(endpoint, gateway))) {
      throw new IllegalArgumentException("Expected an absolute HTTP(S) S3 endpoint without query or fragment");
    }
    String region = option(parameters, "s3Region");
    if (region != null && !region.matches("[a-z0-9][a-z0-9-]*")) throw new IllegalArgumentException("Invalid S3 signing region");
    return new StacAccess(scope, origin, option(parameters, "credentialId"),
        option(parameters, "s3CredentialId"), gateway, region);
  }

  private static String option(Parameters<String> parameters, String name) {
    return parameters == null ? null : StacAssetSelection.nonblank(parameters.get(name, String.class));
  }

  void retainConfiguration(org.integratedmodelling.klab.api.knowledge.Resource.Builder builder, URI collection) {
    if (credentialId != null && sameOrigin(origin, collection)) builder.withParameter("credentialId", credentialId);
    if (s3CredentialId != null) builder.withParameter("s3CredentialId", s3CredentialId);
    if (gateway != null) builder.withParameter("s3Endpoint", gateway.toString());
    if (region != null) builder.withParameter("s3Region", region);
  }

  Request request(URI source, Map<String, String> headers, boolean post) {
    boolean s3 = "s3".equalsIgnoreCase(source.getScheme());
    if (s3 && (source.getHost() == null || source.getRawUserInfo() != null || source.getPort() != -1
        || source.getRawFragment() != null || post)) throw new IllegalArgumentException("Invalid S3 object request");
    URI endpoint = s3 ? endpoint(source) : source;
    if (!CatalogueHttp.isHttp(endpoint) || endpoint.getRawFragment() != null) {
      throw new IllegalArgumentException("Expected an HTTP(S) URL or an S3 object URI");
    }
    if (endpoint.getRawQuery() != null && java.util.Arrays.stream(endpoint.getRawQuery().split("&"))
        .anyMatch(field -> field.toLowerCase(Locale.ROOT).startsWith("x-amz-signature="))) {
      return new Request(endpoint, headers);
    }
    boolean gatewayRequest = gateway != null && AdapterCredentials.matches(gateway.toString(), endpoint);
    boolean aws = awsRegion(endpoint) != null;
    boolean s3Target = s3 || gatewayRequest || aws;
    String id = s3Target && s3CredentialId != null ? s3CredentialId
        : sameOrigin(origin, source) ? credentialId : null;
    // A configured gateway is a distinct trust boundary. Bind its keys to its HTTP URL.
    boolean awsBucketBinding = s3 && gateway == null && aws;
    URI binding = s3Target ? objectBinding(awsBucketBinding ? source : endpoint) : endpoint;
    var credentials = AdapterCredentials.resolve(binding, scope, id);
    if (credentials == null) return new Request(endpoint, headers);
    if (!"s3".equals(credentials.getScheme())) {
      if ((s3Target && s3CredentialId != null) || awsBucketBinding || binding != endpoint) {
        throw new IllegalArgumentException("Signed S3 requests require an S3 credential set");
      }
      var authorized = new LinkedHashMap<>(headers);
      authorized.put("Authorization", AdapterCredentials.http(credentials).header());
      return new Request(endpoint, authorized);
    }
    if (post) throw new IllegalArgumentException("Signed S3 catalogue requests must use GET");
    String requestRegion = region == null ? awsRegion(endpoint) : region;
    if (requestRegion == null) throw new IllegalArgumentException("Set s3Region for a signed S3-compatible endpoint");
    return sign(endpoint, headers, credentials.getParameters(), requestRegion);
  }

  /** Vault prefixes are plain paths. An escaped object name can only use an authorized ancestor. */
  private static URI objectBinding(URI uri) {
    String path = uri.getRawPath();
    int escaped = path.indexOf('%');
    if (escaped < 0) return uri;
    for (String segment : path.split("/", -1)) {
      String decoded = java.net.URLDecoder.decode(segment.replace("+", "%2B"), java.nio.charset.StandardCharsets.UTF_8);
      if (".".equals(decoded) || "..".equals(decoded) || decoded.indexOf('/') >= 0 || decoded.indexOf('\\') >= 0) {
        throw new IllegalArgumentException("Invalid path segment in signed S3 object URI");
      }
    }
    String safePrefix = path.substring(0, path.lastIndexOf('/', escaped) + 1);
    return URI.create(uri.getScheme() + "://" + uri.getRawAuthority() + safePrefix);
  }

  private URI endpoint(URI source) {
    URI configured = gateway;
    if (configured == null) {
      for (String provider : new String[]{"waw4-1", "waw3-1"}) {
        if (source.toString().contains(provider)) configured = URI.create("https://s3." + provider + ".cloudferro.com/swift/v1");
      }
    }
    String base = configured == null ? "https://s3." + (region == null ? "us-east-1" : region) + ".amazonaws.com"
        : configured.toASCIIString().replaceAll("/+$", "");
    String query = source.getRawQuery() == null ? "" : "?" + source.getRawQuery();
    return URI.create(base + "/" + source.getHost() + source.getRawPath() + query);
  }

  private static boolean sameOrigin(URI first, URI second) {
    return first != null && first.getScheme().equalsIgnoreCase(second.getScheme())
        && first.getHost() != null && first.getHost().equalsIgnoreCase(second.getHost())
        && port(first) == port(second);
  }

  private static int port(URI uri) {
    return uri.getPort() != -1 ? uri.getPort() : "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
  }

  private static String awsRegion(URI uri) {
    var matcher = AWS_REGION.matcher(uri.getHost());
    if (matcher.find()) return matcher.group(1);
    return uri.getHost().matches("(?:.+\\.)?s3\\.amazonaws\\.com") ? "us-east-1" : null;
  }

  private static Request sign(URI uri, Map<String, String> headers, Map<String, String> fields, String region) {
    String token = fields.get("sessionToken");
    var keys = token == null || token.isBlank()
        ? AwsBasicCredentials.create(fields.get("accessKey"), fields.get("secretKey"))
        : AwsSessionCredentials.create(fields.get("accessKey"), fields.get("secretKey"), token);
    var request = SdkHttpFullRequest.builder().uri(uri).method(SdkHttpMethod.GET);
    headers.forEach(request::putHeader);
    var signed = AwsS3V4Signer.create().sign(request.build(), AwsS3V4SignerParams.builder()
        .awsCredentials(keys).signingName("s3").signingRegion(Region.of(region))
        .doubleUrlEncode(false).normalizePath(false).enablePayloadSigning(false).build());
    var result = new LinkedHashMap<String, String>();
    signed.headers().forEach((name, values) -> {
      if (!name.equalsIgnoreCase("Host")) result.put(name, String.join(",", values));
    });
    return new Request(uri, result);
  }
}
