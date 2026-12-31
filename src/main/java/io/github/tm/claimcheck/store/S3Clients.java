/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.Metrics;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.utils.Lazy;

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
 * <p>{@link SdkEndpointPolicy} keeps no client whose endpoint is plaintext without
 * {@code allowPlaintextEndpoint}, wherever the SDK took the endpoint from. It checks on
 * construction, which is at proxy startup, and for every client built later. The clients that the
 * default credential chain builds for itself are covered by {@link ProxyIdentityTransportGuard}.
 *
 * <p>Construction builds one S3 and one STS client to check their endpoints, sends nothing, and
 * closes them. Clients that serve requests are still built on the first use of their region or
 * topic, on the calling thread. Building one starts an HTTP client, so this is where a filter
 * thread can block (ADR 0007). Only requests that need that same region or topic wait for it, and
 * they share one build; every other request is answered from the cache. A build that fails is not
 * cached, so each later request for that region or topic builds again until one succeeds.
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

    /**
     * Bounds a single STS call, including retries, so a stalled STS cannot hold a stage open.
     * {@link S3Store} replaces it on every S3 request with what is left of its caller's timeout.
     */
    private static final Duration API_CALL_TIMEOUT = Duration.ofSeconds(30);

    /**
     * Bounds one STS attempt, so a stalled connection is retried rather than consuming the budget.
     * {@link S3Store} replaces it on every S3 request, as it does {@link #API_CALL_TIMEOUT}.
     */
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

    private static final String SESSION_NAME_PREFIX = "claim-check-";
    private static final int MAX_SESSION_NAME_LENGTH = 64;
    private static final String SESSION_NAME_PUNCTUATION = "+=,.@-_";
    private static final char SESSION_NAME_REPLACEMENT = '-';

    private final S3ObjectStoreConfig config;
    private final Lazy<ProfileFile> startupProfile = new Lazy<>(ProfileFile::defaultProfileFile);
    private final SdkEndpointPolicy endpoints;
    private final ProxyIdentity proxyIdentity;
    private final ExecutorService credentialsExecutor;
    private final ExecutorService cleanupExecutor;
    private final int maxProvidersPerRegion;
    private final BoundedResourceCache<String, RegionResources> regions;
    private final CredentialLookupMetrics lookupMetrics = new CredentialLookupMetrics(Metrics.globalRegistry);

    S3Clients(S3ObjectStoreConfig config) {
        this(config, S3Clients::defaultChain, true, System::nanoTime,
                MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION);
    }

    S3Clients(S3ObjectStoreConfig config, AwsCredentialsProvider proxyIdentity) {
        this(config, proxyIdentity, MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION);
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
        this(config, supplying(proxyIdentity), false, System::nanoTime, maxRegions, maxProvidersPerRegion);
    }

    /**
     * Uses the default credential chain, as production does, and takes the clock so that a test can
     * watch a rejection's backoff elapse.
     */
    static S3Clients withDefaultChain(S3ObjectStoreConfig config, LongSupplier nanoTime) {
        return new S3Clients(config, S3Clients::defaultChain, true, nanoTime,
                MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION);
    }

    /** Owns what {@code identity} creates and closes it, as it does the default credential chain. */
    static S3Clients owning(S3ObjectStoreConfig config, Supplier<AwsCredentialsProvider> identity) {
        return new S3Clients(config, identity, true, System::nanoTime,
                MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION);
    }

    private S3Clients(
            S3ObjectStoreConfig config,
            Supplier<AwsCredentialsProvider> identity,
            boolean ownsIdentity,
            LongSupplier nanoTime,
            int maxRegions,
            int maxProvidersPerRegion
    ) {
        this.config = Objects.requireNonNull(config, "config");
        this.endpoints = new SdkEndpointPolicy(config.allowPlaintextEndpoint(), nanoTime);
        this.proxyIdentity = new ProxyIdentity(identity, ownsIdentity, endpoints, nanoTime);
        endpoints.warnIfPlaintextIsAllowed(LOGGER::warn);
        try {
            checkEndpointsAtStartup();
        } catch (RuntimeException e) {
            proxyIdentity.dispose();
            throw e;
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
        proxyIdentity.dispose();
    }

    private static AwsCredentialsProvider defaultChain() {
        return DefaultCredentialsProvider.builder().build();
    }

    private static Supplier<AwsCredentialsProvider> supplying(AwsCredentialsProvider identity) {
        Objects.requireNonNull(identity, "proxyIdentity");
        return () -> identity;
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
                s3, sts, credentialsExecutor, cleanupExecutor, maxProvidersPerRegion, lookupMetrics);
    }

    /**
     * Checks the S3 endpoint this store will use, and the STS endpoint from the SDK's own settings.
     * The latter is checked even when {@code endpointOverride} replaces it for the clients here,
     * because the default credential chain builds its own STS client from those settings.
     */
    private void checkEndpointsAtStartup() {
        buildS3Client(STARTUP_CHECK_REGION).close();
        endpoints.build(SdkEndpointPolicy.Service.STS, () -> stsClientBuilder(STARTUP_CHECK_REGION).build())
                .close();
    }

    private S3AsyncClient buildS3Client(String region) {
        return endpoints.build(SdkEndpointPolicy.Service.S3, () -> withConfiguredEndpoint(
                configured(S3AsyncClient.builder(), region))
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(config.pathStyleAccess())
                        .build())
                .build());
    }

    private StsClient buildStsClient(String region) {
        return endpoints.build(SdkEndpointPolicy.Service.STS,
                () -> withConfiguredEndpoint(stsClientBuilder(region)).build());
    }

    private StsClientBuilder stsClientBuilder(String region) {
        return configured(StsClient.builder(), region)
                .httpClient(UrlConnectionHttpClient.builder().build());
    }

    /**
     * Applies what every client here shares: the region, the proxy identity, the timeouts and retry
     * limit, and the shared AWS files as the startup check read them, so that editing them cannot
     * give a later region an endpoint that was never checked.
     */
    private <B extends AwsClientBuilder<B, ?>> B configured(B builder, String region) {
        return builder.region(Region.of(region))
                .credentialsProvider(proxyIdentity)
                .overrideConfiguration(overrideConfiguration());
    }

    private <B extends AwsClientBuilder<B, ?>> B withConfiguredEndpoint(B builder) {
        var endpoint = config.endpointUri();
        if (endpoint != null) {
            builder.endpointOverride(endpoint);
        }
        return builder;
    }

    private ClientOverrideConfiguration overrideConfiguration() {
        return ClientOverrideConfiguration.builder()
                .defaultProfileFileSupplier(startupProfile::getValue)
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

    /**
     * A region's S3 client, its STS client, and the assume-role providers built from that STS
     * client, closed together so no provider is left refreshing through a closed client.
     */
    private static final class RegionResources implements AutoCloseable {

        private final S3AsyncClient s3;
        private final StsClient sts;
        private final Executor credentialsExecutor;
        private final CredentialLookupMetrics lookupMetrics;
        private final BoundedResourceCache<SessionKey, AsyncCredentialsProvider> providers;

        private RegionResources(
                S3AsyncClient s3,
                StsClient sts,
                Executor credentialsExecutor,
                Executor cleanupExecutor,
                int maxProviders,
                CredentialLookupMetrics lookupMetrics
        ) {
            this.s3 = s3;
            this.sts = sts;
            this.credentialsExecutor = credentialsExecutor;
            this.lookupMetrics = lookupMetrics;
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
            return new AsyncCredentialsProvider(delegate, credentialsExecutor, lookupMetrics);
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
}
