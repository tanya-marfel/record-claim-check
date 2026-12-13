/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Owns the AWS clients and assumed-role credentials providers used by {@link S3Store}, each
 * created on first use and held in a size-bounded cache that closes evicted entries
 * (ADR 0007, ADR 0009).
 *
 * <p>One {@link S3AsyncClient} serves every mapping in a region. Credentials are attached per
 * request instead of per client, so adding a mapping that names another role does not add a
 * connection pool. The proxy's own identity, from the default credential chain, is used only to
 * call {@code sts:AssumeRole}; it is never used against a team bucket.
 */
final class S3Clients implements S3ClientSupplier {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3Clients.class);

    /** Generous enough that a normal deployment never evicts: one client per AWS region. */
    private static final int MAX_CLIENTS = 32;

    /** One provider per role, external id, region, and session name (that is, per topic). */
    private static final int MAX_CREDENTIALS_PROVIDERS = 512;

    private static final int MAX_STS_CLIENTS = 32;

    /** Bounds a single S3 call, including retries, so a stalled store cannot hold a stage open. */
    private static final Duration API_CALL_TIMEOUT = Duration.ofSeconds(30);

    /** Bounds one attempt, so a stalled connection is retried rather than consuming the budget. */
    private static final Duration API_CALL_ATTEMPT_TIMEOUT = Duration.ofSeconds(10);

    /** Bounds retries so a failing store cannot consume the call budget indefinitely. */
    private static final int MAX_ATTEMPTS = 3;

    private static final Duration CREDENTIALS_STALE_TIME = Duration.ofMinutes(1);
    private static final Duration CREDENTIALS_PREFETCH_TIME = Duration.ofMinutes(5);
    private static final Duration ASSUME_ROLE_DURATION = Duration.ofHours(1);

    private final S3ObjectStoreConfig config;
    private final AwsCredentialsProvider proxyIdentity;
    private final ExecutorService credentialsExecutor;
    private final BoundedResourceCache<String, S3AsyncClient> clients;
    private final BoundedResourceCache<String, StsClientHandle> stsClients;
    private final BoundedResourceCache<CredentialsKey, AsyncCredentialsProvider> credentials;

    S3Clients(S3ObjectStoreConfig config) {
        this(config, DefaultCredentialsProvider.builder().build());
    }

    S3Clients(S3ObjectStoreConfig config, AwsCredentialsProvider proxyIdentity) {
        this.config = Objects.requireNonNull(config, "config");
        this.proxyIdentity = Objects.requireNonNull(proxyIdentity, "proxyIdentity");
        this.credentialsExecutor = Executors.newFixedThreadPool(4, daemonThreads());
        this.clients = new BoundedResourceCache<>("S3 client", MAX_CLIENTS);
        this.stsClients = new BoundedResourceCache<>("STS client", MAX_STS_CLIENTS);
        this.credentials = new BoundedResourceCache<>("assume-role credentials provider", MAX_CREDENTIALS_PROVIDERS);

        if (config.usesPlaintextEndpoint()) {
            LOGGER.warn("S3 endpoint override uses plaintext HTTP. "
                    + "This is supported for local MinIO or LocalStack only; production requires TLS.");
        }
    }

    @Override
    public S3AsyncClient clientFor(StorageTarget target) {
        return clients.get(target.region(), this::buildClient);
    }

    @Override
    public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
        var key = new CredentialsKey(
                target.roleArn(),
                target.externalId(),
                target.region(),
                roleSessionName(target.topic()));
        return credentials.get(key, this::buildCredentialsProvider);
    }

    @Override
    public void close() {
        // Close in dependency order: S3 clients, then the providers that sign for them, then STS.
        clients.close();
        credentials.close();
        stsClients.close();
        credentialsExecutor.shutdownNow();
        try {
            if (!credentialsExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                LOGGER.warn("Credentials executor did not terminate within 5s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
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

    private S3AsyncClient buildClient(String region) {
        var builder = S3AsyncClient.builder()
                .region(Region.of(region))
                // Signing credentials are supplied per request from the mapping's assumed role.
                .credentialsProvider(proxyIdentity)
                .overrideConfiguration(overrideConfiguration())
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(config.pathStyleAccess())
                        .build());
        var endpoint = config.endpointUri();
        if (endpoint != null) {
            builder.endpointOverride(endpoint);
        }
        LOGGER.info("Created S3 client for region={}", region);
        return builder.build();
    }

    private AsyncCredentialsProvider buildCredentialsProvider(CredentialsKey key) {
        var request = AssumeRoleRequest.builder()
                .roleArn(key.roleArn())
                .roleSessionName(key.roleSessionName())
                .externalId(key.externalId())
                .durationSeconds((int) ASSUME_ROLE_DURATION.toSeconds())
                .build();
        var sts = stsClients.get(key.region(), this::buildStsClient);
        var delegate = StsAssumeRoleCredentialsProvider.builder()
                .stsClient(sts.client())
                .refreshRequest(request)
                .asyncCredentialUpdateEnabled(true)
                .staleTime(CREDENTIALS_STALE_TIME)
                .prefetchTime(CREDENTIALS_PREFETCH_TIME)
                .build();
        LOGGER.info("Created assume-role credentials provider region={} session={}",
                key.region(), key.roleSessionName());
        return new AsyncCredentialsProvider(delegate, credentialsExecutor);
    }

    private StsClientHandle buildStsClient(String region) {
        var builder = StsClient.builder()
                .region(Region.of(region))
                .credentialsProvider(proxyIdentity)
                .httpClient(UrlConnectionHttpClient.builder().build())
                .overrideConfiguration(overrideConfiguration());
        var endpoint = config.endpointUri();
        if (endpoint != null) {
            builder.endpointOverride(endpoint);
        }
        return new StsClientHandle(builder.build());
    }

    private ClientOverrideConfiguration overrideConfiguration() {
        return ClientOverrideConfiguration.builder()
                .apiCallTimeout(API_CALL_TIMEOUT)
                .apiCallAttemptTimeout(API_CALL_ATTEMPT_TIMEOUT)
                .retryStrategy(retry -> retry.maxAttempts(MAX_ATTEMPTS))
                .build();
    }

    private static ThreadFactory daemonThreads() {
        var counter = new AtomicInteger();
        return runnable -> {
            var thread = new Thread(runnable, "claim-check-credentials-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * Identifies an assume-role credentials provider. The session name is part of the key so that
     * each topic keeps a stable {@code claim-check-{topic}} session in CloudTrail (ADR 0009).
     */
    private record CredentialsKey(String roleArn, String externalId, String region, String roleSessionName) {

        @Override
        public String toString() {
            // Never expose roleArn or externalId.
            return "CredentialsKey[region=" + region + ", session=" + roleSessionName + "]";
        }
    }

    /**
     * Adapts {@link StsClient}, which is {@code SdkAutoCloseable}, to the cache's
     * {@link AutoCloseable} contract.
     */
    private record StsClientHandle(StsClient client) implements AutoCloseable {

        @Override
        public void close() {
            client.close();
        }
    }
}
