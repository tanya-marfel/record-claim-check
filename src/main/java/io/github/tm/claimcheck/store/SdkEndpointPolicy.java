/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.URI;
import java.time.Duration;
import java.util.Optional;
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
 * <p>A rejection is reported at most once in each {@link #REJECTION_BACKOFF}, so that requests
 * which keep failing do not flood the log. It does not stop later builds, each of which is judged
 * by the endpoint resolved for it.
 *
 * <p>Neither the failure nor the report repeats the endpoint or attaches the SDK's exception,
 * which quotes an endpoint it cannot parse.
 */
final class SdkEndpointPolicy {

    /** How long one report stands, and how long a refused credential chain is kept. */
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
    private final AtomicReference<Report> lastReport = new AtomicReference<>();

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
     * @throws IllegalStateException if it may not, or if the client cannot be built
     */
    <C extends AwsClient> C build(Service service, Supplier<C> build) {
        C client = null;
        String reason;
        try {
            client = build.get();
            var objection = objectionTo(client);
            if (objection.isEmpty()) {
                return client;
            }
            reason = "The AWS SDK " + service + " endpoint " + objection.get() + ". Check "
                    + service.endpointSettings();
        } catch (RuntimeException e) {
            reason = "The AWS SDK could not build the " + service + " client ("
                    + e.getClass().getSimpleName() + "). Any AWS SDK setting can cause this, in the environment, "
                    + "system properties, or shared AWS files, including the endpoint: check "
                    + service.endpointSettings();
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
                    + "allowPlaintextEndpoint to true. Check " + Service.STS.endpointSettings()
                    + ", or the endpoint settings of another AWS service if the credential chain calls one");
        }
    }

    private IllegalStateException rejected(String reason) {
        var fresh = new Report(nanoTime.getAsLong());
        var standing = lastReport.updateAndGet(
                previous -> previous != null && previous.standsAt(fresh.atNanos()) ? previous : fresh);
        if (standing == fresh) {
            reporter.accept(reason);
        }
        return new IllegalStateException(reason);
    }

    /**
     * Hands {@code warning} the notice that plaintext is allowed, if it is. This does not depend on
     * an endpoint using it yet: the default credential chain reads the shared AWS files again later,
     * and may then send the proxy identity over plaintext HTTP without anything being refused.
     */
    void warnIfPlaintextIsAllowed(Consumer<String> warning) {
        if (allowPlaintext) {
            warning.accept("allowPlaintextEndpoint is true, so S3 and STS traffic may use plaintext HTTP. "
                    + "This is supported for local MinIO or LocalStack only; production requires TLS.");
        }
    }

    private Optional<String> objectionTo(AwsClient client) {
        return client.serviceClientConfiguration().endpointOverride().flatMap(this::objectionTo);
    }

    /**
     * Says what is wrong with {@code endpoint}. The opt-in for plaintext is offered only when it
     * would be enough, which it is not for an endpoint that cannot be connected to at all.
     */
    private Optional<String> objectionTo(URI endpoint) {
        var scheme = endpoint.getScheme();
        var web = SECURE_SCHEME.equalsIgnoreCase(scheme) || PLAINTEXT_SCHEME.equalsIgnoreCase(scheme);
        if (!web || endpoint.getHost() == null || !hasUsablePort(endpoint)) {
            return Optional.of("must be " + (allowPlaintext ? "an http or https" : "an https")
                    + " URL with a host and a port from 1 to 65535: correct the setting that names it, "
                    + "or remove it to connect to AWS");
        }
        if (!isAllowedScheme(scheme)) {
            return Optional.of("must use https: remove the setting that names it to connect to AWS, or, "
                    + "for local testing only, set allowPlaintextEndpoint to true");
        }
        return Optional.empty();
    }

    private boolean isAllowedScheme(String scheme) {
        return SECURE_SCHEME.equalsIgnoreCase(scheme)
                || allowPlaintext && PLAINTEXT_SCHEME.equalsIgnoreCase(scheme);
    }

    static boolean hasUsablePort(URI endpoint) {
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

    private record Report(long atNanos) {

        private boolean standsAt(long nowNanos) {
            return nowNanos - atNanos < REJECTION_BACKOFF.toNanos();
        }
    }
}
