/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3ClientsTest {

    private static final StaticCredentialsProvider PROXY_IDENTITY =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("test-access-key", "test-secret-key"));

    private S3Clients clients;

    @AfterEach
    void tearDown() {
        if (clients != null) {
            clients.close();
        }
    }

    @Test
    void reusesOneClientPerRegion() {
        clients = newClients();

        var first = clientFor(clients, target("eu-west-1", "orders.large", "role/claim-check/orders"));
        var second = clientFor(clients, target("eu-west-1", "orders.other", "role/claim-check/other"));
        var otherRegion = clientFor(clients, target("us-east-1", "orders.large", "role/claim-check/orders"));

        assertSame(first, second, "mappings sharing a region share one client and connection pool");
        assertNotSame(first, otherRegion);
    }

    @Test
    void reusesOneCredentialsProviderPerRoleExternalIdRegionAndTopic() {
        clients = newClients();
        var target = target("eu-west-1", "orders.large", "role/claim-check/orders");

        var first = credentialsFor(clients, target);
        var second = credentialsFor(clients, target);

        assertSame(first, second);
    }

    @Test
    void separatesCredentialsProvidersThatDifferInRoleOrTopic() {
        clients = newClients();
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");

        var byRole = credentialsFor(clients, target("eu-west-1", "orders.large", "role/claim-check/other"));
        var byTopic = credentialsFor(clients, target("eu-west-1", "orders.small", "role/claim-check/orders"));
        var byRegion = credentialsFor(clients, target("us-east-1", "orders.large", "role/claim-check/orders"));
        var baseline = credentialsFor(clients, orders);

        assertNotSame(baseline, byRole);
        assertNotSame(baseline, byTopic);
        assertNotSame(baseline, byRegion);
    }

    @Test
    void closeIsIdempotentAndRefusesLaterUse() {
        clients = newClients();
        clientFor(clients, target("eu-west-1", "orders.large", "role/claim-check/orders"));

        clients.close();
        clients.close();

        assertThrows(IllegalStateException.class,
                () -> clientFor(clients, target("eu-west-1", "orders.large", "role/claim-check/orders")));
    }

    @Test
    void acceptsAPlaintextEndpointForLocalDevelopment() {
        clients = new S3Clients(new S3ObjectStoreConfig("http://localhost:4566", true), PROXY_IDENTITY);

        var client = clientFor(clients, target("us-east-1", "orders.large", "role/claim-check/orders"));

        assertTrue(client != null);
    }

    @ParameterizedTest
    @CsvSource({
            "orders.large, claim-check-orders.large",
            "orders_large, claim-check-orders_large",
            "orders-large, claim-check-orders-large",
            "Orders.Large, claim-check-Orders.Large",
            "a, claim-check-a"
    })
    void roleSessionNameIsPrefixedAndKeepsKafkaTopicCharacters(String topic, String expected) {
        assertEquals(expected, S3Clients.roleSessionName(topic));
    }

    @Test
    void roleSessionNameReplacesCharactersStsDoesNotAccept() {
        var sessionName = S3Clients.roleSessionName("orders/large payloads:v1#é");

        assertEquals("claim-check-orders-large-payloads-v1--", sessionName);
    }

    @Test
    void roleSessionNameIsTruncatedToTheStsLimit() {
        var sessionName = S3Clients.roleSessionName("t".repeat(200));

        assertEquals(64, sessionName.length());
        assertTrue(sessionName.startsWith("claim-check-t"));
    }

    @Test
    void roleSessionNameCarriesNothingButTheTopic() {
        var sessionName = S3Clients.roleSessionName("orders.large");

        assertEquals("claim-check-orders.large", sessionName);
    }

    @Test
    void closingAClientDoesNotCloseTheSharedProxyIdentity() {
        var identity = new TrackingIdentity();
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), identity);
        clientFor(clients, target("eu-west-1", "orders.large", "role/claim-check/orders"));
        credentialsFor(clients, target("eu-west-1", "orders.large", "role/claim-check/orders"));

        clients.close();
        clients = null;

        assertFalse(identity.closed,
                "closing an SDK client closes every closeable in its configuration, so the identity "
                        + "shared by every regional client must not be handed over; "
                        + "a caller-supplied identity outlives the clients that signed with it");
    }

    @Test
    void evictingARegionAlsoDropsTheCredentialsProvidersBuiltFromItsStsClient() {
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 1, 8);
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");
        var first = credentialsFor(clients, orders);

        credentialsFor(clients, target("us-east-1", "orders.large", "role/claim-check/orders"));
        var afterEviction = credentialsFor(clients, orders);

        assertNotSame(first, afterEviction,
                "a provider must not outlive the STS client it was built from");
    }

    @Test
    void aRegionsClientsAreRebuiltTogetherAfterEviction() {
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 1, 8);
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");
        var first = clientFor(clients, orders);

        clientFor(clients, target("us-east-1", "orders.large", "role/claim-check/orders"));

        assertNotSame(first, clientFor(clients, orders));
    }

    @Test
    void aColdRegionIsNeverBuiltOnTheCallingThread() {
        var builder = new HeldExecutor();
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 8, 8, builder);

        var pending = clients.accessFor(target("eu-west-1", "orders.large", "role/claim-check/orders"));

        assertFalse(pending.toCompletableFuture().isDone(),
                "building a client reads the shared config profile and starts an HTTP client, "
                        + "which must not happen on a proxy event loop");

        builder.release();

        assertNotNull(pending.toCompletableFuture().join().client());
    }

    @Test
    void aWarmRegionIsAnsweredWithoutLeavingTheCallingThread() {
        var builder = new HeldExecutor();
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 8, 8, builder);
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");
        builder.release();
        clients.accessFor(orders).toCompletableFuture().join();

        builder.hold();
        var repeated = clients.accessFor(orders);

        assertTrue(repeated.toCompletableFuture().isDone(),
                "a request whose clients are cached is two hash lookups, not a thread handoff");
        builder.release();
    }

    @Test
    void aNewTopicInAWarmRegionIsStillBuiltOffTheCallingThread() {
        var builder = new HeldExecutor();
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 8, 8, builder);
        builder.release();
        clients.accessFor(target("eu-west-1", "orders.large", "role/claim-check/orders"))
                .toCompletableFuture().join();

        builder.hold();
        var newTopic = clients.accessFor(target("eu-west-1", "orders.small", "role/claim-check/orders"));

        assertFalse(newTopic.toCompletableFuture().isDone(),
                "building a credentials provider starts a background refresh thread, "
                        + "so it does not belong on the calling thread either");
        builder.release();
    }

    @Test
    void aFullBuilderQueueShedsRetriablyRatherThanWaiting() {
        var builder = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy());
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 8, 8, builder);
        var occupied = new CountDownLatch(1);
        builder.execute(() -> await(occupied));
        clients.accessFor(target("eu-west-1", "orders.large", "role/claim-check/orders"));

        var shed = clients.accessFor(target("us-east-1", "orders.large", "role/claim-check/orders"));

        var failure = assertThrows(CompletionException.class, shed.toCompletableFuture()::join);
        var reported = assertInstanceOf(ObjectStoreException.class, failure.getCause());
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, reported.reason(),
                "a cold-start burst is load, so it is retriable rather than a permanent failure");
        occupied.countDown();
    }

    private S3Clients newClients() {
        return new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(20, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * A single-threaded builder executor a test can hold shut, so that the thread asking for a
     * client can be observed while the client is still unbuilt.
     */
    private static final class HeldExecutor extends ThreadPoolExecutor {

        private volatile CountDownLatch gate = new CountDownLatch(1);

        private HeldExecutor() {
            super(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        private void hold() {
            gate = new CountDownLatch(1);
        }

        private void release() {
            gate.countDown();
        }

        @Override
        protected void beforeExecute(Thread thread, Runnable task) {
            await(gate);
        }
    }

    /**
     * Stands in for a workload-identity provider, which is closeable and must keep refreshing
     * for as long as any client is still signing with it.
     */
    private static final class TrackingIdentity implements AwsCredentialsProvider, SdkAutoCloseable {

        private volatile boolean closed;

        @Override
        public AwsBasicCredentials resolveCredentials() {
            return AwsBasicCredentials.create("test-access-key", "test-secret-key");
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static StorageTarget target(String region, String topic, String rolePath) {
        return new StorageTarget(
                "orders-large-payloads",
                "example-claim-checks-orders",
                region,
                "arn:aws:iam::111122223333:" + rolePath,
                "111122223333",
                "example-external-id-change-me",
                topic
        );
    }

    /**
     * Resolves the access for {@code target} and waits for it, so that a test reads like the
     * single call it is. Creation happens on the supplier's builder executor, which is the point
     * of the stage; nothing here is a filter thread, so waiting is fine.
     */
    private static S3Access accessFor(S3Clients clients, StorageTarget target) {
        return clients.accessFor(target).toCompletableFuture().join();
    }

    private static S3AsyncClient clientFor(S3Clients clients, StorageTarget target) {
        return accessFor(clients, target).client();
    }

    private static IdentityProvider<AwsCredentialsIdentity> credentialsFor(
            S3Clients clients,
            StorageTarget target
    ) {
        return accessFor(clients, target).credentials();
    }
}
