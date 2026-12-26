/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;

/**
 * Configuration for the {@link S3ObjectStore} plugin.
 *
 * <p>Bucket, region, IAM role, and key prefix are never configured here: they belong to the
 * per-topic storage mappings (ADR 0008, ADR 0009). Only endpoint addressing is configurable.
 *
 * <p>A plaintext {@code endpointOverride} is rejected, so that the proxy does not start, unless
 * {@code allowPlaintextEndpoint} is set. The same setting governs the S3 and STS endpoints that the
 * AWS SDK takes from its own settings, which {@link SdkEndpointPolicy} checks.
 *
 * @param endpointOverride       optional HTTP(S) endpoint for MinIO or LocalStack; test and
 *                               development only, and {@code null} in production so the SDK
 *                               resolves the regional AWS endpoint over TLS
 * @param pathStyleAccess        whether to use path-style addressing for that endpoint; test and
 *                               development only, defaulting to {@code false}
 * @param allowPlaintextEndpoint whether an S3 or STS endpoint may use plaintext {@code http};
 *                               local testing only, defaulting to {@code false}
 */
public record S3ObjectStoreConfig(
        String endpointOverride,
        Boolean pathStyleAccess,
        Boolean allowPlaintextEndpoint
) {

    private static final String HTTPS = "https";
    private static final String HTTP = "http";

    public S3ObjectStoreConfig {
        pathStyleAccess = pathStyleAccess != null && pathStyleAccess;
        allowPlaintextEndpoint = allowPlaintextEndpoint != null && allowPlaintextEndpoint;
        if (endpointOverride != null) {
            validateEndpoint(endpointOverride);
            if (!allowPlaintextEndpoint && isPlaintext(endpointOverride)) {
                throw new IllegalArgumentException("endpointOverride must not use plaintext http: "
                        + "remove it to connect to AWS, or, for local testing only, "
                        + "set allowPlaintextEndpoint to true");
            }
        }
    }

    /**
     * Creates a production configuration that resolves regional AWS endpoints over TLS.
     */
    public static S3ObjectStoreConfig defaults() {
        return new S3ObjectStoreConfig(null, false, false);
    }

    /**
     * Returns the configured endpoint as a {@link URI}, or {@code null} when none is set.
     */
    public URI endpointUri() {
        return endpointOverride == null ? null : URI.create(endpointOverride);
    }

    /**
     * Returns {@code true} when the configured endpoint uses plaintext HTTP, which a configuration
     * can do only with {@code allowPlaintextEndpoint} set, for local test and development stores
     * such as MinIO or LocalStack.
     */
    public boolean usesPlaintextEndpoint() {
        return endpointOverride != null && isPlaintext(endpointOverride);
    }

    private static boolean isPlaintext(String endpoint) {
        return HTTP.equals(schemeOf(URI.create(endpoint)));
    }

    private static void validateEndpoint(String endpoint) {
        if (endpoint.isBlank()) {
            throw new IllegalArgumentException("endpointOverride must not be blank when present");
        }
        var uri = parseWithoutEchoingInput(endpoint);
        if (!uri.isAbsolute() || uri.getHost() == null) {
            throw new IllegalArgumentException("endpointOverride must be an absolute URI with a host");
        }
        var scheme = schemeOf(uri);
        if (!HTTPS.equals(scheme) && !HTTP.equals(scheme)) {
            throw new IllegalArgumentException("endpointOverride must use http or https");
        }
        if (!SdkEndpointPolicy.hasUsablePort(uri)) {
            throw new IllegalArgumentException("endpointOverride must use a port from 1 to 65535");
        }
    }

    private static String schemeOf(URI uri) {
        return uri.getScheme().toLowerCase(Locale.ROOT);
    }

    /**
     * Parses {@code endpoint}, dropping the parser's own exception from the failure chain.
     * {@link URISyntaxException} repeats the malformed endpoint in its message, and an endpoint may
     * carry credentials in its userinfo or query, so attaching it as the cause would let
     * operator-supplied values reach the startup log (ADR 0010).
     */
    private static URI parseWithoutEchoingInput(String endpoint) {
        try {
            return new URI(endpoint);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("endpointOverride must be a valid URI");
        }
    }

    /**
     * Redacted, because plugin configuration values are never logged (ADR 0010).
     */
    @Override
    public String toString() {
        return "S3ObjectStoreConfig[redacted]";
    }
}
