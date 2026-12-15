/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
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
 * <p>Nothing is created on the thread that asks for it. Building an AWS client reads the shared
 * configuration profile from disk, to resolve defaults such as FIPS endpoints, and starts an HTTP
 * client, which is far too slow for a proxy event loop (ADR 0007). A request whose clients are
 * already cached is answered from two hash lookups with a completed stage; only a first use for a
 * region or topic is handed to the builder executor, and the wait for it is paid by a builder
 * thread rather than by the event loop or by a lookup for any other region or topic.
 */
final class S3Clients implements S3ClientSupplier {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3Clients.class);

    /** Generous enough that a normal deployment never evicts: one entry per AWS region. */
    private static final int MAX_REGIONS = 32;

    /** One provider per role, external id, and session name (that is, per topic) within a region. */
    private static final int MAX_CREDENTIALS_PROVIDERS_PER_REGION = 512;

    private static final int CREDENTIALS_THREADS = 4;

    /**
     * Bounds the credential work that may be waiting at once. A resolve is normally an in-memory
     * read of cached credentials; only a first use or a refresh the background prefetch missed
     * calls STS. If STS slows down, requests are shed as retriable rather than queued without
     * limit, which would hold heap and leave every queued request to time out anyway.
     */
    private static final int MAX_PENDING_CREDENTIAL_RESOLUTIONS = 256;

    /** Bounds pending resource closes; an entry is only queued when a cache evicts. */
    private static final int MAX_PENDING_CLEANUPS = 128;

    /**
     * Two at a time is enough: a region or topic is built once and then cached, so this runs at
     * startup, on a mapping change, and after an eviction, never in steady state.
     */
    private static final int CLIENT_BUILDER_THREADS = 2;

    /**
     * Bounds the cold-start work waiting at once. A burst of first requests across many mappings
     * is shed as retriable rather than queued without limit, which would hold heap and leave every
     * queued request to time out anyway.
     */
    private static final int MAX_PENDING_CLIENT_BUILDS = 64;

    /** Bounds a single S3 call, including retries, so a stalled store cannot hold a stage open. */
    private static final Duration API_CALL_TIMEOUT = Duration.ofSeconds(30);

    /** Bounds one attempt, so a stalled connection is retried rather than consuming the budget. */
    private static final Duration API_CALL_ATTEMPT_TIMEOUT = Duration.ofSeconds(10);

    /** Bounds retries so a failing store cannot consume the call budget indefinitely. */
    private static final int MAX_ATTEMPTS = 3;

    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(5);

    private static final Duration CREDENTIALS_STALE_TIME = Duration.ofMinutes(1);
    private static final Duration CREDENTIALS_PREFETCH_TIME = Duration.ofMinutes(5);
    private static final Duration ASSUME_ROLE_DURATION = Duration.ofHours(1);

    private final S3ObjectStoreConfig config;
    private final AwsCredentialsProvider proxyIdentity;
    private final boolean ownsProxyIdentity;
    private final AwsCredentialsProvider sharedProxyIdentity;
    private final ExecutorService credentialsExecutor;
    private final ExecutorService cleanupExecutor;
    private final ExecutorService builderExecutor;
    private final int maxProvidersPerRegion;
    private final BoundedResourceCache<String, RegionResources> regions;

    S3Clients(S3ObjectStoreConfig config) {
        this(config, DefaultCredentialsProvider.builder().build(), true,
                MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION, null);
    }

    S3Clients(S3ObjectStoreConfig config, AwsCredentialsProvider proxyIdentity) {
        this(config, proxyIdentity, false, MAX_REGIONS, MAX_CREDENTIALS_PROVIDERS_PER_REGION, null);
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
        this(config, proxyIdentity, false, maxRegions, maxProvidersPerRegion, null);
    }

    /**
     * Takes the builder executor as well, so that a test can hold creation open and observe what
     * the calling thread does while a region is still being built.
     */
    S3Clients(
            S3ObjectStoreConfig config,
            AwsCredentialsProvider proxyIdentity,
            int maxRegions,
            int maxProvidersPerRegion,
            ExecutorService builderExecutor
    ) {
        this(config, proxyIdentity, false, maxRegions, maxProvidersPerRegion,
                Objects.requireNonNull(builderExecutor, "builderExecutor"));
    }

    private S3Clients(
            S3ObjectStoreConfig config,
            AwsCredentialsProvider proxyIdentity,
            boolean ownsProxyIdentity,
            int maxRegions,
            int maxProvidersPerRegion,
            ExecutorService suppliedBuilderExecutor
    ) {
        this.config = Objects.requireNonNull(config, "config");
        this.proxyIdentity = Objects.requireNonNull(proxyIdentity, "proxyIdentity");
        this.ownsProxyIdentity = ownsProxyIdentity;
        this.sharedProxyIdentity = new SharedCredentialsProvider(proxyIdentity);
        this.credentialsExecutor = boundedPool(
                CREDENTIALS_THREADS, MAX_PENDING_CREDENTIAL_RESOLUTIONS, "claim-check-credentials-");
        this.cleanupExecutor = boundedPool(1, MAX_PENDING_CLEANUPS, "claim-check-store-cleanup-");
        this.builderExecutor = suppliedBuilderExecutor != null
                ? suppliedBuilderExecutor
                : boundedPool(CLIENT_BUILDER_THREADS, MAX_PENDING_CLIENT_BUILDS, "claim-check-client-builder-");
        this.maxProvidersPerRegion = maxProvidersPerRegion;
        this.regions = new BoundedResourceCache<>("regional AWS clients", maxRegions, cleanupExecutor);

        if (config.usesPlaintextEndpoint()) {
            LOGGER.warn("S3 endpoint override uses plaintext HTTP. "
                    + "This is supported for local MinIO or LocalStack only; production requires TLS.");
        }
    }

    @Override
    public CompletionStage<S3Access> accessFor(StorageTarget target) {
        var key = sessionKeyFor(target);
        var cached = cachedAccess(target.region(), key);
        return cached != null
                ? CompletableFuture.completedFuture(cached)
                : buildAccess(target.region(), key);
    }

    /**
     * Returns the access for {@code region} and {@code key} when the region's clients and the
     * session's credentials provider are both already cached, and {@code null} when either would
     * have to be built. Two hash lookups, no creation: safe wherever the caller runs.
     */
    private S3Access cachedAccess(String region, SessionKey key) {
        var resources = regions.peek(region);
        if (resources == null) {
            return null;
        }
        var credentials = resources.cachedCredentialsFor(key);
        return credentials == null ? null : new S3Access(resources.s3(), credentials);
    }

    /**
     * Creates whatever is missing on the builder executor.
     *
     * <p>Concurrent first requests for the same region do not build it twice: the cache lets one
     * of them build and the rest wait on that build, on builder threads rather than on the threads
     * that asked. That wait is off the cache's monitor, so a cold region holds up neither a warm
     * lookup nor a build for another region. A rejected submission means the builder queue is
     * full, which is load, so it becomes a retriable failure rather than a wait.
     */
    private CompletionStage<S3Access> buildAccess(String region, SessionKey key) {
        try {
            return CompletableFuture.supplyAsync(() -> {
                var resources = regions.get(region, this::buildRegion);
                return new S3Access(resources.s3(), resources.credentialsFor(key));
            }, builderExecutor);
        }
        catch (RejectedExecutionException e) {
            return CompletableFuture.failedFuture(new ObjectStoreException(
                    Reason.THROTTLED_OR_UNAVAILABLE,
                    "AWS client creation rejected: builder queue is full"));
        }
    }

    private static SessionKey sessionKeyFor(StorageTarget target) {
        return new SessionKey(
                target.roleArn(),
                target.externalId(),
                roleSessionName(target.topic()));
    }

    /**
     * Stops creating clients, closes the regional resources, lets the closes that earlier
     * evictions queued finish, stops credential resolution, and only then closes the proxy
     * identity when this instance created it, so that the identity outlives every client that
     * signed with it.
     *
     * <p>Creation stops first, and waits rather than interrupts: a build that is already running
     * finishes and registers its clients in the cache, which then closes them. Interrupting it
     * could leave a connection pool open with nothing holding it.
     */
    @Override
    public void close() {
        stopClientCreation();
        regions.close();
        finishQueuedCleanups();
        stopCredentialResolution();
        closeProxyIdentityIfOwned();
    }

    /**
     * Builds the STS role session name for {@code topic}: {@code claim-check-{topic}} reduced to
     * the characters STS accepts and truncated to 64 characters (ADR 0009). It carries no payload
     * data, object key, or credential.
     */
    static String roleSessionName(String topic) {
        var raw = "claim-check-" + topic;
        var sanitized = new StringBuilder(Math.min(raw.length(), 64));
        for (int i = 0; i < raw.length() && sanitized.length() < 64; i++) {
            char c = raw.charAt(i);
            boolean allowed = Character.isLetterOrDigit(c) && c < 128
                    || c == '+' || c == '=' || c == ',' || c == '.' || c == '@' || c == '-' || c == '_';
            sanitized.append(allowed ? c : '-');
        }
        return sanitized.toString();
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

    private S3AsyncClient buildS3Client(String region) {
        var builder = S3AsyncClient.builder()
                .region(Region.of(region))
                .credentialsProvider(sharedProxyIdentity)
                .overrideConfiguration(overrideConfiguration())
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(config.pathStyleAccess())
                        .build());
        var endpoint = config.endpointUri();
        if (endpoint != null) {
            builder.endpointOverride(endpoint);
        }
        return builder.build();
    }

    private StsClient buildStsClient(String region) {
        var builder = StsClient.builder()
                .region(Region.of(region))
                .credentialsProvider(sharedProxyIdentity)
                .httpClient(UrlConnectionHttpClient.builder().build())
                .overrideConfiguration(overrideConfiguration());
        var endpoint = config.endpointUri();
        if (endpoint != null) {
            builder.endpointOverride(endpoint);
        }
        return builder.build();
    }

    private ClientOverrideConfiguration overrideConfiguration() {
        return ClientOverrideConfiguration.builder()
                .apiCallTimeout(API_CALL_TIMEOUT)
                .apiCallAttemptTimeout(API_CALL_ATTEMPT_TIMEOUT)
                .retryStrategy(retry -> retry.maxAttempts(MAX_ATTEMPTS))
                .build();
    }

    private void stopClientCreation() {
        builderExecutor.shutdown();
        awaitTermination(builderExecutor, "Client builder");
    }

    private void finishQueuedCleanups() {
        cleanupExecutor.shutdown();
        awaitTermination(cleanupExecutor, "Store cleanup");
    }

    private void stopCredentialResolution() {
        credentialsExecutor.shutdownNow();
        awaitTermination(credentialsExecutor, "Credentials");
    }

    private void closeProxyIdentityIfOwned() {
        if (ownsProxyIdentity && proxyIdentity instanceof SdkAutoCloseable closeable) {
            closeable.close();
        }
    }

    private static void awaitTermination(ExecutorService executor, String name) {
        try {
            if (!executor.awaitTermination(SHUTDOWN_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
                LOGGER.warn("{} executor did not terminate within {}", name, SHUTDOWN_TIMEOUT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Builds a fixed pool whose queue is bounded, so work that cannot keep up is rejected at
     * submission rather than accumulating on the heap. Rejection is handled by the caller: a
     * credential resolution becomes a retriable failure, and a resource close falls back to the
     * calling thread.
     */
    private static ExecutorService boundedPool(int threads, int queueCapacity, String threadPrefix) {
        return new ThreadPoolExecutor(
                threads,
                threads,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                daemonThreads(threadPrefix),
                new ThreadPoolExecutor.AbortPolicy());
    }

    private static ThreadFactory daemonThreads(String prefix) {
        var counter = new AtomicInteger();
        return runnable -> {
            var thread = new Thread(runnable, prefix + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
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

        private S3AsyncClient s3() {
            return s3;
        }

        private AsyncCredentialsProvider credentialsFor(SessionKey key) {
            return providers.get(key, this::buildCredentialsProvider);
        }

        /**
         * Returns the provider for {@code key} when it is already built, and {@code null}
         * otherwise. Building one starts a background refresh thread, so it does not belong on the
         * thread that asked for it either.
         */
        private AsyncCredentialsProvider cachedCredentialsFor(SessionKey key) {
            return providers.peek(key);
        }

        private AsyncCredentialsProvider buildCredentialsProvider(SessionKey key) {
            var request = AssumeRoleRequest.builder()
                    .roleArn(key.roleArn())
                    .roleSessionName(key.roleSessionName())
                    .externalId(key.externalId())
                    .durationSeconds((int) ASSUME_ROLE_DURATION.toSeconds())
                    .build();
            var delegate = StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(sts)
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
         * releases only its own credential cache, never the STS client.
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
