/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.awscore.AwsClient;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Owns the AWS clients and assumed-role credentials providers used by {@link S3Store}, each
 * created on first use and held in a size-bounded cache that closes evicted entries
 * (ADR 0007, ADR 0009).
 *
 * <p>Resources are grouped by region, because their lifetimes are entangled: a credentials
 * provider keeps refreshing through the STS client it was built from, so an STS client must not
 * outlive, or be outlived by, the providers that depend on it. One {@link RegionResources} entry
 * therefore owns a region's S3 client, its STS client, and every provider built from that STS
 * client, and eviction closes the three together. A provider is never left holding a closed
 * client: it leaves the cache with it, and the next request rebuilds the group.
 *
 * <p>One {@link S3AsyncClient} serves every mapping in a region. Credentials are attached per
 * request instead of per client, so adding a mapping that names another role does not add a
 * connection pool. The proxy's own identity, from the default credential chain, is used only to
 * call {@code sts:AssumeRole}; it is never used against a team bucket.
 *
 * <p>No client is kept whose endpoint is plaintext without {@code allowPlaintextEndpoint}. The
 * check reads the endpoint the SDK resolved for the client, so it covers the endpoints the SDK
 * takes from environment variables, system properties, and the shared configuration file. It runs
 * on construction, which is at proxy startup, and again for every client built later.
 *
 * <p>The first use of a region or topic builds its resources on the calling thread. Building an
 * AWS client reads the shared configuration profile from disk and starts an HTTP client, so this
 * is the one place a filter thread can block (ADR 0007). Only requests that need that same region
 * or topic wait for it, and they share one build; every other request is answered from the cache.
 */
final class S3Clients implements S3ClientSupplier {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3Clients.class);

    /** Generous enough that a normal deployment never evicts: one entry per AWS region. */
    private static final int MAX_REGIONS = 32;

    /** One provider per role, external id, and session name (that is, per topic) within a region. */
    private static final int MAX_CREDENTIALS_PROVIDERS_PER_REGION = 512;

    private static final int CREDENTIALS_THREADS = 4;

    private static final String CREDENTIALS_THREAD_PREFIX = "claim-check-credentials-";

    /**
     * Bounds the credential work that may be waiting at once. A resolve is normally an in-memory
     * read of cached credentials; only a first use or a refresh the background prefetch missed
     * calls STS. If STS slows down, requests are shed as retriable rather than queued without
     * limit, which would hold heap and leave every queued request to time out anyway.
     */
    private static final int MAX_PENDING_CREDENTIAL_RESOLUTIONS = 256;

    private static final int CLEANUP_THREADS = 1;

    private static final String CLEANUP_THREAD_PREFIX = "claim-check-store-cleanup-";

    /** Bounds pending resource closes; an entry is only queued when a cache evicts. */
    private static final int MAX_PENDING_CLEANUPS = 128;

    /** Bounds a single S3 call, including retries, so a stalled store cannot hold a stage open. */
    private static final Duration API_CALL_TIMEOUT = Duration.ofSeconds(30);

    /** Bounds one attempt, so a stalled connection is retried rather than consuming the budget. */
    private static final Duration API_CALL_ATTEMPT_TIMEOUT = Duration.ofSeconds(10);

    /** Bounds retries so a failing store cannot consume the call budget indefinitely. */
    private static final int MAX_ATTEMPTS = 3;

    /** How long shutdown waits for each executor to finish. */
    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);

    /** Credentials this close to expiry are refreshed before they are handed out. */
    private static final Duration CREDENTIALS_STALE_TIME = Duration.ofMinutes(1);

    /** The background refresh starts this long before the credentials expire. */
    private static final Duration CREDENTIALS_PREFETCH_TIME = Duration.ofMinutes(5);

    /** Lifetime requested for each assumed-role session. */
    private static final Duration ASSUME_ROLE_DURATION = Duration.ofHours(1);

    /** Stands in for a mapping's region while endpoints are checked at startup; nothing is sent. */
    private static final String STARTUP_CHECK_REGION = Region.US_EAST_1.id();

    private static final String SECURE_SCHEME = "https";
    private static final String PLAINTEXT_SCHEME = "http";

    private static final String SESSION_NAME_PREFIX = "claim-check-";
    private static final int MAX_SESSION_NAME_LENGTH = 64;
    private static final String SESSION_NAME_PUNCTUATION = "+=,.@-_";
    private static final char SESSION_NAME_REPLACEMENT = '-';

    private final S3ObjectStoreConfig config;
    private final AwsCredentialsProvider proxyIdentity;
    private final boolean ownsProxyIdentity;
    private final AwsCredentialsProvider sharedProxyIdentity;
    private final ExecutorService credentialsExecutor;
    private final ExecutorService cleanupExecutor;
    private final int maxProvidersPerRegion;
    private final BoundedResourceCache<String, RegionResources> regions;

    S3Clients(S3ObjectStoreConfig config) {
        this(config, DefaultCredentialsProvider.builder().build(), true,
                MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION);
    }

    S3Clients(S3ObjectStoreConfig config, AwsCredentialsProvider proxyIdentity) {
        this(config, proxyIdentity, false, MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION);
    }

    /**
     * Capacities are parameters here so that eviction can be exercised without standing up
     * thirty-two regions' worth of clients.
     */
    S3Clients(
            S3ObjectStoreConfig config,
            AwsCredentialsProvider proxyIdentity,
            int maxRegions,
            int maxProvidersPerRegion
    ) {
        this(config, proxyIdentity, false, maxRegions, maxProvidersPerRegion);
    }

    private S3Clients(
            S3ObjectStoreConfig config,
            AwsCredentialsProvider proxyIdentity,
            boolean ownsProxyIdentity,
            int maxRegions,
            int maxProvidersPerRegion
    ) {
        this.config = Objects.requireNonNull(config, "config");
        this.proxyIdentity = Objects.requireNonNull(proxyIdentity, "proxyIdentity");
        this.ownsProxyIdentity = ownsProxyIdentity;
        this.sharedProxyIdentity = new SharedCredentialsProvider(proxyIdentity);
        if (verifyEndpointsAtStartup()) {
            LOGGER.warn("S3 or STS traffic uses plaintext HTTP because allowPlaintextEndpoint is true. "
                    + "This is supported for local MinIO or LocalStack only; production requires TLS.");
        }
        this.credentialsExecutor = BoundedExecutors.fixedPool(
                CREDENTIALS_THREADS, MAX_PENDING_CREDENTIAL_RESOLUTIONS, CREDENTIALS_THREAD_PREFIX);
        this.cleanupExecutor = BoundedExecutors.fixedPool(
                CLEANUP_THREADS, MAX_PENDING_CLEANUPS, CLEANUP_THREAD_PREFIX);
        this.maxProvidersPerRegion = maxProvidersPerRegion;
        this.regions = new BoundedResourceCache<>("regional AWS clients", maxRegions, cleanupExecutor);
    }

    @Override
    public S3AsyncClient clientFor(StorageTarget target) {
        return regionFor(target).s3;
    }

    @Override
    public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
        var key = new SessionKey(
                target.roleArn(),
                target.externalId(),
                roleSessionName(target.topic()));
        return regionFor(target).credentialsFor(key);
    }

    /**
     * Closes the regional resources, lets the closes that earlier evictions queued finish, stops
     * credential resolution, and only then closes the proxy identity when this instance created
     * it, so that the identity outlives every client that signed with it.
     */
    @Override
    public void close() {
        regions.close();
        finishQueuedCleanups();
        stopCredentialResolution();
        closeProxyIdentityIfOwned();
    }

    /**
     * Builds the STS role session name for {@code topic}: {@code claim-check-{topic}} reduced to
     * the characters STS accepts and truncated to {@value #MAX_SESSION_NAME_LENGTH} characters (ADR 0009). It carries no payload
     * data, object key, or credential.
     */
    static String roleSessionName(String topic) {
        return (SESSION_NAME_PREFIX + topic).chars()
                .limit(MAX_SESSION_NAME_LENGTH)
                .map(c -> isAllowedInSessionName((char) c) ? c : SESSION_NAME_REPLACEMENT)
                .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                .toString();
    }

    private static boolean isAllowedInSessionName(char c) {
        return Ascii.isLetterOrDigit(c) || SESSION_NAME_PUNCTUATION.indexOf(c) >= 0;
    }

    private RegionResources regionFor(StorageTarget target) {
        return regions.get(target.region(), this::buildRegion);
    }

    private RegionResources buildRegion(String region) {
        var s3 = buildS3Client(region);
        StsClient sts;
        try {
            sts = buildStsClient(region);
        } catch (RuntimeException e) {
            s3.close();
            throw e;
        }
        LOGGER.info("Created AWS clients for region={}", region);
        return new RegionResources(
                s3, sts, credentialsExecutor, cleanupExecutor, maxProvidersPerRegion);
    }

    /**
     * Checks the S3 endpoint this store will use, and the STS endpoint from the SDK's own settings.
     * The latter is checked even when {@code endpointOverride} replaces it for the clients here,
     * because the default credential chain builds its own STS client from those settings.
     *
     * @return whether either endpoint is an allowed plaintext one
     */
    private boolean verifyEndpointsAtStartup() {
        try (var s3 = buildS3Client(STARTUP_CHECK_REGION);
             var sts = withAllowedEndpoint(SdkService.STS,
                     () -> stsClientBuilder(STARTUP_CHECK_REGION).build())) {
            return usesPlaintext(s3) || usesPlaintext(sts);
        }
    }

    private S3AsyncClient buildS3Client(String region) {
        return withAllowedEndpoint(SdkService.S3, () -> withConfiguredEndpoint(
                configured(S3AsyncClient.builder(), region))
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(config.pathStyleAccess())
                        .build())
                .build());
    }

    private StsClient buildStsClient(String region) {
        return withAllowedEndpoint(SdkService.STS,
                () -> withConfiguredEndpoint(stsClientBuilder(region)).build());
    }

    private StsClientBuilder stsClientBuilder(String region) {
        return configured(StsClient.builder(), region)
                .httpClient(UrlConnectionHttpClient.builder().build());
    }

    /**
     * Applies what every client here shares: the region, the proxy identity, and the timeouts and
     * retry limit.
     */
    private <B extends AwsClientBuilder<B, ?>> B configured(B builder, String region) {
        return builder.region(Region.of(region))
                .credentialsProvider(sharedProxyIdentity)
                .overrideConfiguration(overrideConfiguration());
    }

    private <B extends AwsClientBuilder<B, ?>> B withConfiguredEndpoint(B builder) {
        var endpoint = config.endpointUri();
        if (endpoint != null) {
            builder.endpointOverride(endpoint);
        }
        return builder;
    }

    /**
     * Builds a client and closes it again, failing, when the endpoint the SDK resolved for it may
     * not be used. Neither failure repeats the endpoint or attaches the SDK's exception, which
     * quotes an endpoint it cannot parse.
     */
    private <C extends AwsClient> C withAllowedEndpoint(SdkService service, Supplier<C> build) {
        C client;
        boolean allowed;
        try {
            client = build.get();
            allowed = client.serviceClientConfiguration().endpointOverride()
                    .map(this::isAllowed)
                    .orElse(true);
        } catch (RuntimeException e) {
            throw new IllegalStateException("The AWS SDK could not build the " + service + " client ("
                    + e.getClass().getSimpleName() + "). Check " + service.endpointSettings());
        }
        if (!allowed) {
            client.close();
            throw new IllegalStateException("The AWS SDK " + service + " endpoint must use https: "
                    + "remove the setting that names it to connect to AWS, or, for local testing only, set "
                    + "allowPlaintextEndpoint to true. Check " + service.endpointSettings());
        }
        return client;
    }

    private boolean isAllowed(URI endpoint) {
        var scheme = endpoint.getScheme();
        return SECURE_SCHEME.equalsIgnoreCase(scheme)
                || config.allowPlaintextEndpoint() && PLAINTEXT_SCHEME.equalsIgnoreCase(scheme);
    }

    private static boolean usesPlaintext(AwsClient client) {
        return client.serviceClientConfiguration().endpointOverride()
                .filter(endpoint -> PLAINTEXT_SCHEME.equalsIgnoreCase(endpoint.getScheme()))
                .isPresent();
    }

    private ClientOverrideConfiguration overrideConfiguration() {
        return ClientOverrideConfiguration.builder()
                .apiCallTimeout(API_CALL_TIMEOUT)
                .apiCallAttemptTimeout(API_CALL_ATTEMPT_TIMEOUT)
                .retryStrategy(retry -> retry.maxAttempts(MAX_ATTEMPTS))
                .build();
    }

    private void finishQueuedCleanups() {
        cleanupExecutor.shutdown();
        BoundedExecutors.awaitTermination(cleanupExecutor, "Store cleanup", SHUTDOWN_TIMEOUT);
    }

    private void stopCredentialResolution() {
        credentialsExecutor.shutdownNow();
        BoundedExecutors.awaitTermination(credentialsExecutor, "Credentials", SHUTDOWN_TIMEOUT);
    }

    private void closeProxyIdentityIfOwned() {
        if (ownsProxyIdentity && proxyIdentity instanceof SdkAutoCloseable closeable) {
            closeable.close();
        }
    }

    /**
     * A region's S3 client, its STS client, and the assume-role providers built from that STS
     * client, closed together so no provider is left refreshing through a closed client.
     */
    private static final class RegionResources implements AutoCloseable {

        private final S3AsyncClient s3;
        private final StsClient sts;
        private final Executor credentialsExecutor;
        private final BoundedResourceCache<SessionKey, AsyncCredentialsProvider> providers;

        private RegionResources(
                S3AsyncClient s3,
                StsClient sts,
                Executor credentialsExecutor,
                Executor cleanupExecutor,
                int maxProviders
        ) {
            this.s3 = s3;
            this.sts = sts;
            this.credentialsExecutor = credentialsExecutor;
            this.providers = new BoundedResourceCache<>(
                    "assume-role credentials provider", maxProviders, cleanupExecutor);
        }

        private AsyncCredentialsProvider credentialsFor(SessionKey key) {
            return providers.get(key, this::buildCredentialsProvider);
        }

        private AsyncCredentialsProvider buildCredentialsProvider(SessionKey key) {
            var request = AssumeRoleRequest.builder()
                    .roleArn(key.roleArn())
                    .roleSessionName(key.roleSessionName())
                    .externalId(key.externalId())
                    .durationSeconds(Math.toIntExact(ASSUME_ROLE_DURATION.toSeconds()))
                    .build();
            var delegate = StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(new RedactingStsClient(sts, key.roleSessionName()))
                    .refreshRequest(request)
                    .asyncCredentialUpdateEnabled(true)
                    .staleTime(CREDENTIALS_STALE_TIME)
                    .prefetchTime(CREDENTIALS_PREFETCH_TIME)
                    .build();
            LOGGER.info("Created assume-role credentials provider session={}", key.roleSessionName());
            return new AsyncCredentialsProvider(delegate, credentialsExecutor);
        }

        /**
         * Closes the providers before the STS client they refresh through. Closing a provider
         * releases only its own credential cache, never the STS client, which the providers reach
         * through a {@link RedactingStsClient} that does not close what it delegates to.
         */
        @Override
        public void close() {
            providers.close();
            sts.close();
            s3.close();
        }
    }

    /** A service whose endpoint the SDK can take from its own settings. */
    private enum SdkService {
        S3("AWS_ENDPOINT_URL_S3", "aws.endpointUrlS3"),
        STS("AWS_ENDPOINT_URL_STS", "aws.endpointUrlSts");

        private final String variable;
        private final String property;

        SdkService(String variable, String property) {
            this.variable = variable;
            this.property = property;
        }

        private String endpointSettings() {
            return variable + ", AWS_ENDPOINT_URL, the " + property + " and aws.endpointUrl system "
                    + "properties, and endpoint_url in the shared AWS configuration file";
        }
    }

    /**
     * Identifies an assume-role credentials provider within a region. The session name is part of
     * the key so that each topic keeps a stable {@code claim-check-{topic}} session in CloudTrail
     * (ADR 0009).
     */
    private record SessionKey(String roleArn, String externalId, String roleSessionName) {

        /**
         * Names the session only, so that neither {@code roleArn} nor {@code externalId} can reach
         * a log.
         */
        @Override
        public String toString() {
            return "SessionKey[session=" + roleSessionName + "]";
        }
    }

    /**
     * Hands the proxy identity to a client without handing over its lifetime.
     *
     * <p>Closing an SDK client closes every closeable value in its configuration, the credentials
     * provider included. The same provider backs every regional client here, so passing it
     * directly would let one evicted client close the identity the surviving clients still sign
     * with, and a workload-identity provider could no longer refresh. This wrapper is not
     * closeable, so the SDK leaves it alone and {@link S3Clients#close()} closes the real provider
     * once, after every client that used it has stopped.
     */
    private record SharedCredentialsProvider(AwsCredentialsProvider delegate) implements AwsCredentialsProvider {

        @Override
        public AwsCredentials resolveCredentials() {
            return delegate.resolveCredentials();
        }

        @Override
        public String toString() {
            return "SharedCredentialsProvider";
        }
    }
}
