/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.awscore.AwsClient;

/**
 * Keeps no AWS client whose resolved endpoint may not be used. The endpoint is read from the built
 * client, so it includes the ones the SDK takes from environment variables, system properties, and
 * the shared configuration file.
 *
 * <p>A rejection is remembered for {@link #REJECTION_BACKOFF} and repeated without building
 * anything, because building reads the shared configuration file and starts an HTTP client, on a
 * filter thread for the first use of a region. One rejection stands for both services: a region
 * needs both clients. Corrected settings are picked up by the first build after the backoff.
 * Failures that arrive together are reported once.
 *
 * <p>Neither the failure nor the report repeats the endpoint or attaches the SDK's exception,
 * which quotes an endpoint it cannot parse.
 */
final class SdkEndpointPolicy {

    /** How long a rejection is repeated before the settings are read again. */
    static final Duration REJECTION_BACKOFF = Duration.ofSeconds(30);

    private static final Logger LOGGER = LoggerFactory.getLogger(SdkEndpointPolicy.class);

    private static final String SECURE_SCHEME = "https";
    private static final String PLAINTEXT_SCHEME = "http";

    private static final int UNSPECIFIED_PORT = -1;
    private static final int LOWEST_PORT = 1;
    private static final int HIGHEST_PORT = 65_535;

    private final boolean allowPlaintext;
    private final LongSupplier nanoTime;
    private final Consumer<String> reporter;
    private final AtomicReference<Rejection> lastRejection = new AtomicReference<>();

    SdkEndpointPolicy(boolean allowPlaintext, LongSupplier nanoTime) {
        this(allowPlaintext, nanoTime, LOGGER::error);
    }

    /** Takes the clock and the report so that a test can watch the backoff elapse. */
    SdkEndpointPolicy(boolean allowPlaintext, LongSupplier nanoTime, Consumer<String> reporter) {
        this.allowPlaintext = allowPlaintext;
        this.nanoTime = nanoTime;
        this.reporter = reporter;
    }

    /**
     * Returns the client that {@code build} creates, if the endpoint resolved for it may be used.
     *
     * @throws IllegalStateException if it may not, if the client cannot be built, or if a build was
     *                               rejected within the last {@link #REJECTION_BACKOFF}
     */
    <C extends AwsClient> C build(Service service, Supplier<C> build) {
        var recent = lastRejection.get();
        if (recent != null && recent.standsAt(nanoTime.getAsLong())) {
            throw new IllegalStateException(recent.reason());
        }
        C client = null;
        String reason;
        try {
            client = build.get();
            if (isAllowed(client)) {
                return client;
            }
            reason = "The AWS SDK " + service + " endpoint must be an https URL with a host and a usable port: "
                    + "remove the setting that names it to connect to AWS, or, for local testing only, set "
                    + "allowPlaintextEndpoint to true. Check " + service.endpointSettings();
        } catch (RuntimeException e) {
            reason = "The AWS SDK could not build the " + service + " client ("
                    + e.getClass().getSimpleName() + "). Check " + service.endpointSettings();
        }
        closeRejected(client);
        throw rejected(reason);
    }

    /**
     * Refuses a request that would be sent with {@code protocol}, if that may not be used.
     *
     * @throws IllegalStateException if it may not
     */
    void requireAllowedRequest(String protocol) {
        if (!isAllowedScheme(protocol)) {
            throw rejected("The AWS SDK must use https to obtain the proxy identity: remove the setting "
                    + "that names a plaintext endpoint, or, for local testing only, set "
                    + "allowPlaintextEndpoint to true. Check " + Service.STS.endpointSettings());
        }
    }

    private IllegalStateException rejected(String reason) {
        var fresh = new Rejection(reason, nanoTime.getAsLong());
        var standing = lastRejection.updateAndGet(
                previous -> previous != null && previous.standsAt(fresh.atNanos()) ? previous : fresh);
        if (standing == fresh) {
            reporter.accept(reason);
        }
        return new IllegalStateException(reason);
    }

    /** Whether {@code client} resolved an endpoint that uses plaintext HTTP. */
    static boolean usesPlaintext(AwsClient client) {
        return client.serviceClientConfiguration().endpointOverride()
                .filter(endpoint -> PLAINTEXT_SCHEME.equalsIgnoreCase(endpoint.getScheme()))
                .isPresent();
    }

    private boolean isAllowed(AwsClient client) {
        return client.serviceClientConfiguration().endpointOverride()
                .map(this::isAllowed)
                .orElse(true);
    }

    private boolean isAllowed(URI endpoint) {
        return endpoint.getHost() != null && hasUsablePort(endpoint) && isAllowedScheme(endpoint.getScheme());
    }

    private boolean isAllowedScheme(String scheme) {
        return SECURE_SCHEME.equalsIgnoreCase(scheme)
                || allowPlaintext && PLAINTEXT_SCHEME.equalsIgnoreCase(scheme);
    }

    private static boolean hasUsablePort(URI endpoint) {
        var port = endpoint.getPort();
        return port == UNSPECIFIED_PORT || port >= LOWEST_PORT && port <= HIGHEST_PORT;
    }

    private void closeRejected(AwsClient client) {
        if (client == null) {
            return;
        }
        try {
            client.close();
        } catch (RuntimeException e) {
            LOGGER.warn("Closing a rejected AWS client failed: {}", e.getClass().getSimpleName());
        }
    }

    /** A service whose endpoint the SDK can take from its own settings. */
    enum Service {
        S3("AWS_ENDPOINT_URL_S3", "aws.endpointUrlS3"),
        STS("AWS_ENDPOINT_URL_STS", "aws.endpointUrlSts");

        private final String variable;
        private final String property;

        Service(String variable, String property) {
            this.variable = variable;
            this.property = property;
        }

        private String endpointSettings() {
            return variable + ", AWS_ENDPOINT_URL, the " + property + " and aws.endpointUrl system "
                    + "properties, and endpoint_url in the shared AWS configuration file";
        }
    }

    private record Rejection(String reason, long atNanos) {

        private boolean standsAt(long nowNanos) {
            return nowNanos - atNanos < REJECTION_BACKOFF.toNanos();
        }
    }
}
