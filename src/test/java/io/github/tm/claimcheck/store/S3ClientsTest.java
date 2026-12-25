/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static io.github.tm.claimcheck.store.TestTargets.ORDERS_REGION;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_ROLE_PATH;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_TOPIC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3ClientsTest {

    private static final AwsBasicCredentials PROXY_CREDENTIALS =
            AwsBasicCredentials.create("test-access-key", "test-secret-key");

    private static final StaticCredentialsProvider PROXY_IDENTITY =
            StaticCredentialsProvider.create(PROXY_CREDENTIALS);

    private static final String OTHER_REGION = "us-east-1";
    private static final String OTHER_ROLE_PATH = "role/claim-check/other";
    private static final String OTHER_TOPIC = "orders.other";
    private static final String SMALL_ORDERS_TOPIC = "orders.small";

    /** A port nothing listens on, so an assume-role fails the way an unreachable STS does. */
    private static final String UNREACHABLE_HOST = "127.0.0.1";
    private static final String UNREACHABLE_ENDPOINT = "http://" + UNREACHABLE_HOST + ":1";

    private static final String SESSION_NAME_PREFIX = "claim-check-";
    private static final int STS_SESSION_NAME_LIMIT = 64;

    private static final int ONE_REGION = 1;
    private static final int PROVIDERS_PER_REGION = 8;

    private static final int CONCURRENT_CALLERS = 4;
    private static final int REGIONS_IN_PLAY = 4;
    private static final long PATIENCE_SECONDS = 30;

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

        var first = clients.clientFor(ordersIn(ORDERS_REGION));
        var second = clients.clientFor(TestTargets.orders(ORDERS_REGION, OTHER_TOPIC, OTHER_ROLE_PATH));
        var otherRegion = clients.clientFor(ordersIn(OTHER_REGION));

        assertSame(first, second, "mappings sharing a region share one client and connection pool");
        assertNotSame(first, otherRegion);
    }

    @Test
    void reusesOneCredentialsProviderPerRoleExternalIdRegionAndTopic() {
        clients = newClients();
        var target = ordersIn(ORDERS_REGION);

        var first = clients.credentialsFor(target);
        var second = clients.credentialsFor(target);

        assertSame(first, second);
    }

    @Test
    void separatesCredentialsProvidersThatDifferInRoleOrTopic() {
        clients = newClients();

        var baseline = clients.credentialsFor(ordersIn(ORDERS_REGION));
        var byRole = clients.credentialsFor(TestTargets.orders(ORDERS_REGION, ORDERS_TOPIC, OTHER_ROLE_PATH));
        var byTopic = clients.credentialsFor(TestTargets.orders(ORDERS_REGION, SMALL_ORDERS_TOPIC, ORDERS_ROLE_PATH));
        var byRegion = clients.credentialsFor(ordersIn(OTHER_REGION));

        assertNotSame(baseline, byRole);
        assertNotSame(baseline, byTopic);
        assertNotSame(baseline, byRegion);
    }

    @Test
    void closeIsIdempotentAndRefusesLaterUse() {
        clients = newClients();
        clients.clientFor(ordersIn(ORDERS_REGION));

        clients.close();
        clients.close();

        assertThrows(IllegalStateException.class, () -> clients.clientFor(ordersIn(ORDERS_REGION)));
    }

    @Test
    void buildsClientsForAPlaintextEndpointThatIsExplicitlyAllowed() {
        clients = new S3Clients(new S3ObjectStoreConfig("http://localhost:4566", true, true), PROXY_IDENTITY);

        assertNotNull(clients.clientFor(ordersIn(OTHER_REGION)));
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

        assertEquals(SESSION_NAME_PREFIX + "orders-large-payloads-v1--", sessionName);
    }

    @ParameterizedTest
    @MethodSource("topicLengthsThatFitTheStsLimit")
    void roleSessionNameIsKeptWholeUpToTheStsLimit(int topicLength) {
        var topic = "t".repeat(topicLength);

        assertEquals(SESSION_NAME_PREFIX + topic, S3Clients.roleSessionName(topic));
    }

    static IntStream topicLengthsThatFitTheStsLimit() {
        var longestTopic = STS_SESSION_NAME_LIMIT - SESSION_NAME_PREFIX.length();
        return IntStream.of(1, longestTopic - 1, longestTopic);
    }

    @ParameterizedTest
    @MethodSource("topicLengthsBeyondTheStsLimit")
    void roleSessionNameIsTruncatedToTheStsLimit(int topicLength) {
        var sessionName = S3Clients.roleSessionName("t".repeat(topicLength));

        assertEquals(STS_SESSION_NAME_LIMIT, sessionName.length());
        assertTrue(sessionName.startsWith(SESSION_NAME_PREFIX + "t"));
    }

    static IntStream topicLengthsBeyondTheStsLimit() {
        var longestTopic = STS_SESSION_NAME_LIMIT - SESSION_NAME_PREFIX.length();
        return IntStream.of(longestTopic + 1, 3 * STS_SESSION_NAME_LIMIT);
    }

    @Test
    void closingAClientDoesNotCloseTheSharedProxyIdentity() {
        var identity = new TrackingIdentity();
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), identity);
        clients.clientFor(ordersIn(ORDERS_REGION));
        clients.credentialsFor(ordersIn(ORDERS_REGION));

        clients.close();
        clients = null;

        assertFalse(identity.closed,
                "closing an SDK client closes every closeable in its configuration, so the identity "
                        + "shared by every regional client must not be handed over; "
                        + "a caller-supplied identity outlives the clients that signed with it");
    }

    @Test
    void evictingARegionAlsoDropsTheCredentialsProvidersBuiltFromItsStsClient() {
        clients = newClientsHoldingOneRegion();
        var orders = ordersIn(ORDERS_REGION);
        var first = clients.credentialsFor(orders);

        clients.credentialsFor(ordersIn(OTHER_REGION));
        var afterEviction = clients.credentialsFor(orders);

        assertNotSame(first, afterEviction,
                "a provider must not outlive the STS client it was built from");
    }

    @Test
    void aRegionsClientsAreRebuiltTogetherAfterEviction() {
        clients = newClientsHoldingOneRegion();
        var orders = ordersIn(ORDERS_REGION);
        var first = clients.clientFor(orders);

        clients.clientFor(ordersIn(OTHER_REGION));

        assertNotSame(first, clients.clientFor(orders));
    }

    /**
     * Drives a real assume-role against an endpoint nothing answers on, so that the failure is the
     * SDK's own. A test of the redaction on its own would keep passing if this store stopped
     * routing assume-role through it, so this one asserts that what the SDK could log has already
     * been redacted by the time it leaves the call.
     */
    @Test
    void aFailedAssumeRoleIsRedactedBeforeItLeavesTheStsCall() {
        clients = new S3Clients(new S3ObjectStoreConfig(UNREACHABLE_ENDPOINT, true, true), PROXY_IDENTITY);
        var identity = clients.credentialsFor(ordersIn(ORDERS_REGION));

        var thrown = assertThrows(CompletionException.class,
                () -> identity.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

        var rendered = rendered(thrown);
        assertTrue(rendered.contains("STS assume-role failed"),
                "a refresh logs whatever escapes it, so the failure must be redacted where it is thrown");
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(thrown),
                "an unreachable STS is an outage, so the request may be retried");
        assertFalse(rendered.contains(TestTargets.ORDERS_ROLE_ARN), "the role being assumed must not reach a log");
        assertFalse(rendered.contains(TestTargets.ORDERS_EXTERNAL_ID), "the external id must not reach a log");
        assertFalse(rendered.contains(UNREACHABLE_HOST), "the configured endpoint must not reach a log");
    }

    /**
     * Renders {@code failure} the way a log does when a throwable is attached to it, so that an
     * assertion covers the messages of its causes and not only its own.
     */
    private static String rendered(Throwable failure) {
        var text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    /**
     * Shuts down while other threads are still asking for clients, which is what a proxy restart
     * under load does. Every other shutdown test here closes first and then uses, so none covers
     * the window where the two overlap.
     *
     * <p>A caller racing the close may be served or may be told the cache has closed. Anything
     * else, a hang or a failure of another kind, would mean shutdown is not safe to run while the
     * filter is still working.
     *
     * <p>The callers build on their first pass and read the cache after that, so which of the two
     * a close lands on is left to the scheduler. The case where a close lands in the middle of one
     * build is covered deterministically, with latches, by
     * {@code BoundedResourceCacheTest.aResourceBuiltAfterTheCacheClosesIsClosedByItsBuilder}.
     */
    @Test
    void closingWhileOtherThreadsAreStillUsingItServesOrRefusesAndNothingElse() throws Exception {
        clients = newClients();
        var served = new AtomicInteger();
        var refused = new AtomicInteger();
        var unexpected = new ConcurrentLinkedQueue<Throwable>();
        var firstServed = new CountDownLatch(1);
        var stop = new AtomicBoolean();
        var callers = new ArrayList<Thread>();

        for (var caller = 0; caller < CONCURRENT_CALLERS; caller++) {
            var thread = new Thread(() -> {
                while (!stop.get()) {
                    for (var region = 0; region < REGIONS_IN_PLAY; region++) {
                        try {
                            var target = ordersIn("eu-west-" + region);
                            clients.clientFor(target);
                            clients.credentialsFor(target);
                            served.incrementAndGet();
                            firstServed.countDown();
                        }
                        catch (IllegalStateException e) {
                            refused.incrementAndGet();
                        }
                        catch (RuntimeException | Error e) {
                            unexpected.add(e);
                            return;
                        }
                    }
                }
            });
            thread.setDaemon(true);
            callers.add(thread);
            thread.start();
        }

        assertTrue(firstServed.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "no caller was served before the close");
        var closeReturned = closeOnAnotherThread();

        assertTrue(closeReturned.await(PATIENCE_SECONDS, TimeUnit.SECONDS),
                "close did not return while callers were still asking, so shutdown can be held up by load");
        stop.set(true);
        for (var caller : callers) {
            caller.join(TimeUnit.SECONDS.toMillis(PATIENCE_SECONDS));
            assertFalse(caller.isAlive(), "a caller did not return after the close");
        }

        assertTrue(unexpected.isEmpty(),
                () -> "a caller failed with something other than a closed cache: " + unexpected.peek());
        assertTrue(served.get() > 0);
        assertTrue(refused.get() > 0, "callers kept running past the close, so some must have been refused");
    }

    /**
     * Two threads closing at once. {@code S3Clients.close} has no guard of its own; it relies on
     * each thing it closes being safe to close twice.
     */
    @Test
    void closingFromTwoThreadsAtOnceIsSafe() throws Exception {
        clients = newClients();
        clients.clientFor(ordersIn(ORDERS_REGION));
        var failures = new ConcurrentLinkedQueue<Throwable>();
        var bothReturned = new CountDownLatch(2);
        var startTogether = new CountDownLatch(1);

        for (var closer = 0; closer < 2; closer++) {
            var thread = new Thread(() -> {
                try {
                    startTogether.await(PATIENCE_SECONDS, TimeUnit.SECONDS);
                    clients.close();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                catch (RuntimeException | Error e) {
                    failures.add(e);
                }
                finally {
                    bothReturned.countDown();
                }
            });
            thread.setDaemon(true);
            thread.start();
        }
        startTogether.countDown();

        assertTrue(bothReturned.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "a concurrent close did not return");
        assertTrue(failures.isEmpty(), () -> "closing twice at once failed: " + failures.peek());
    }

    /**
     * Closes on a thread of its own, so a close that never returns fails the test rather than
     * hanging it.
     */
    private CountDownLatch closeOnAnotherThread() {
        var returned = new CountDownLatch(1);
        var closer = new Thread(() -> {
            clients.close();
            returned.countDown();
        });
        closer.setDaemon(true);
        closer.start();
        return returned;
    }

    private S3Clients newClients() {
        return new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY);
    }

    private S3Clients newClientsHoldingOneRegion() {
        return new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, ONE_REGION, PROVIDERS_PER_REGION);
    }

    private static StorageTarget ordersIn(String region) {
        return TestTargets.orders(region, ORDERS_TOPIC, ORDERS_ROLE_PATH);
    }

    /**
     * Stands in for a workload-identity provider, which is closeable and must keep refreshing
     * for as long as any client is still signing with it.
     */
    private static final class TrackingIdentity implements AwsCredentialsProvider, SdkAutoCloseable {

        private volatile boolean closed;

        @Override
        public AwsBasicCredentials resolveCredentials() {
            return PROXY_CREDENTIALS;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
