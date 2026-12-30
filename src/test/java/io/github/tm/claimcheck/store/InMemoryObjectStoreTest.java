/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.channel.embedded.EmbeddedChannel;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.ServiceBasedPluginFactoryRegistry;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.internal.filter.NettyFilterContext;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryObjectStoreTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    /** Generous bound for cases that are not about the size limit itself. */
    private static final long MAX_BYTES = 64 * 1024;

    private static final StorageTarget ORDERS_TARGET = new StorageTarget(
            "orders-large-payloads",
            "example-claim-checks-orders",
            "eu-west-1",
            "arn:aws:iam::111122223333:role/claim-check/orders",
            "111122223333",
            "example-external-id-change-me",
            "orders.large"
    );

    private static final StorageTarget PAYMENTS_TARGET = new StorageTarget(
            "payments-large-payloads",
            "example-claim-checks-payments",
            "us-east-1",
            "arn:aws:iam::444455556666:role/claim-check/payments",
            "444455556666",
            null,
            "payments.large"
    );

    @Test
    void storageTargetValidatesFieldsAndRedactsToString() {
        String text = ORDERS_TARGET.toString();
        assertTrue(text.contains("orders-large-payloads"));
        assertTrue(text.contains("orders.large"));
        assertFalse(text.contains("example-external-id-change-me"));
        assertFalse(text.contains("arn:aws:iam::111122223333"));
        assertFalse(text.contains("111122223333"));
        assertFalse(text.contains("example-claim-checks-orders"));

        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                " ", "bucket", "eu-west-1", "arn", "111122223333", null, "topic"));
        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                "id", "", "eu-west-1", "arn", "111122223333", null, "topic"));
        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                "id", "bucket", null, "arn", "111122223333", null, "topic"));
        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                "id", "bucket", "eu-west-1", " ", "111122223333", null, "topic"));
        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                "id", "bucket", "eu-west-1", "arn", "", null, "topic"));
        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                "id", "bucket", "eu-west-1", "arn", "111122223333", "   ", "topic"));
        assertThrows(IllegalArgumentException.class, () -> new StorageTarget(
                "id", "bucket", "eu-west-1", "arn", "111122223333", null, ""));
    }

    @Test
    void objectStoreExceptionRequiresReason() {
        assertThrows(NullPointerException.class, () -> new ObjectStoreException(null, "bad"));
        var ex = new ObjectStoreException(ObjectStoreException.Reason.TIMEOUT, "timed out");
        assertEquals(ObjectStoreException.Reason.TIMEOUT, ex.reason());
    }

    @Test
    void configValidatesAndRedactsToString() {
        assertNull(new InMemoryObjectStoreConfig(null).storeId());
        var config = new InMemoryObjectStoreConfig("test-store-1");
        assertEquals("test-store-1", config.storeId());
        assertFalse(config.toString().contains("test-store-1"));

        assertThrows(IllegalArgumentException.class, () -> new InMemoryObjectStoreConfig(""));
        assertThrows(IllegalArgumentException.class, () -> new InMemoryObjectStoreConfig("   "));
    }

    @Test
    void storesObjectsKeyedByBucketAndObjectKeyAndOverwritesInPlace() {
        byte[] ordersPayload = "orders-payload".getBytes(StandardCharsets.UTF_8);
        byte[] paymentsPayload = "payments-payload".getBytes(StandardCharsets.UTF_8);
        String sharedKey = "claim-checks/shared/0000";

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.put(ORDERS_TARGET, sharedKey, ordersPayload, TIMEOUT).toCompletableFuture().join();
            store.put(PAYMENTS_TARGET, sharedKey, paymentsPayload, TIMEOUT).toCompletableFuture().join();

            assertEquals(2, store.objectCount());
            assertArrayEquals(ordersPayload, store.get(ORDERS_TARGET, sharedKey, MAX_BYTES, TIMEOUT).toCompletableFuture().join());
            assertArrayEquals(paymentsPayload, store.get(PAYMENTS_TARGET, sharedKey, MAX_BYTES, TIMEOUT).toCompletableFuture().join());

            // Overwriting the same bucket + key does not create a second object.
            byte[] updated = "orders-payload-v2".getBytes(StandardCharsets.UTF_8);
            store.put(ORDERS_TARGET, sharedKey, updated, TIMEOUT).toCompletableFuture().join();

            assertEquals(2, store.objectCount());
            assertArrayEquals(updated, store.get(ORDERS_TARGET, sharedKey, MAX_BYTES, TIMEOUT).toCompletableFuture().join());
            assertArrayEquals(paymentsPayload, store.get(PAYMENTS_TARGET, sharedKey, MAX_BYTES, TIMEOUT).toCompletableFuture().join());
        }
    }

    @Test
    void copiesBytesDefensivelyOnPutAndGet() {
        byte[] original = new byte[] { 1, 2, 3, 4 };
        String key = "claim-checks/orders.large/abcd";

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.put(ORDERS_TARGET, key, original, TIMEOUT).toCompletableFuture().join();
            original[0] = 99;

            byte[] downloaded = store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT).toCompletableFuture().join();
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, downloaded);

            downloaded[1] = 88;
            assertArrayEquals(new byte[] { 1, 2, 3, 4 },
                    store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT).toCompletableFuture().join());
        }
    }

    @Test
    void missingObjectFailsWithNotFound() {
        try (var store = InMemoryObjectStore.newStandalone()) {
            ObjectStoreException ex = unwrapFailure(store.get(ORDERS_TARGET, "claim-checks/orders.large/missing", MAX_BYTES, TIMEOUT));
            assertEquals(ObjectStoreException.Reason.NOT_FOUND, ex.reason());
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void supportsInjectingEveryReasonForPutAndGet(ObjectStoreException.Reason reason) {
        String key = "claim-checks/orders.large/key";
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.failPut(ORDERS_TARGET.bucketName(), key, reason);
            assertEquals(reason, unwrapFailure(store.put(ORDERS_TARGET, key, payload, TIMEOUT)).reason());
            assertFalse(store.contains(ORDERS_TARGET.bucketName(), key));

            // Other bucket is unaffected by key-scoped fault.
            store.put(PAYMENTS_TARGET, key, payload, TIMEOUT).toCompletableFuture().join();
            assertTrue(store.contains(PAYMENTS_TARGET.bucketName(), key));

            store.clearFaults();
            store.put(ORDERS_TARGET, key, payload, TIMEOUT).toCompletableFuture().join();

            store.failGetForBucket(ORDERS_TARGET.bucketName(), reason);
            assertEquals(reason, unwrapFailure(store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT)).reason());
            assertArrayEquals(payload, store.get(PAYMENTS_TARGET, key, MAX_BYTES, TIMEOUT).toCompletableFuture().join());
        }
    }

    @Test
    void supportsOneShotFailuresCorruptionAndSimulatedRemoval() {
        String key = "claim-checks/orders.large/digest";
        byte[] payload = "original-bytes".getBytes(StandardCharsets.UTF_8);
        byte[] corrupted = "corrupted-bytes".getBytes(StandardCharsets.UTF_8);

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.failNextPut(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE);
            assertEquals(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE,
                    unwrapFailure(store.put(ORDERS_TARGET, key, payload, TIMEOUT)).reason());
            // Next put succeeds.
            store.put(ORDERS_TARGET, key, payload, TIMEOUT).toCompletableFuture().join();

            store.failNextGet(ObjectStoreException.Reason.ACCESS_DENIED);
            assertEquals(ObjectStoreException.Reason.ACCESS_DENIED,
                    unwrapFailure(store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT)).reason());
            // Next get succeeds.
            assertArrayEquals(payload, store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT).toCompletableFuture().join());

            // Corrupt returned bytes without altering stored object existence.
            store.corrupt(ORDERS_TARGET.bucketName(), key, corrupted);
            assertArrayEquals(corrupted, store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT).toCompletableFuture().join());

            store.clearFaults();
            assertArrayEquals(payload, store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT).toCompletableFuture().join());

            // Simulate expired/missing object.
            store.removeObject(ORDERS_TARGET.bucketName(), key);
            assertEquals(ObjectStoreException.Reason.NOT_FOUND,
                    unwrapFailure(store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT)).reason());
        }
    }

    @Test
    void supportsIncompleteAsyncStagesAndFailsPendingOnClose() {
        String key = "claim-checks/orders.large/async";
        byte[] payload = "async-bytes".getBytes(StandardCharsets.UTF_8);

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.delayPuts(true);
            store.delayGets(true);

            CompletionStage<Void> putStage = store.put(ORDERS_TARGET, key, payload, TIMEOUT);
            assertFalse(putStage.toCompletableFuture().isDone());
            assertEquals(1, store.pendingPutCount());

            assertTrue(store.completeNextPendingPut());
            assertTrue(putStage.toCompletableFuture().isDone());
            putStage.toCompletableFuture().join();

            CompletionStage<byte[]> getStage = store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT);
            assertFalse(getStage.toCompletableFuture().isDone());
            assertEquals(1, store.pendingGetCount());

            assertTrue(store.completeNextPendingGet());
            assertArrayEquals(payload, getStage.toCompletableFuture().join());

            // Closing the store fails any still-pending operations and rejects new ones.
            CompletionStage<byte[]> pendingOnClose = store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT);
            assertFalse(pendingOnClose.toCompletableFuture().isDone());

            store.close();
            store.close(); // idempotent
            assertTrue(store.isClosed());

            assertEquals(ObjectStoreException.Reason.OTHER, unwrapFailure(pendingOnClose).reason());
            assertEquals(ObjectStoreException.Reason.OTHER,
                    unwrapFailure(store.put(ORDERS_TARGET, key, payload, TIMEOUT)).reason());
            assertEquals(ObjectStoreException.Reason.OTHER,
                    unwrapFailure(store.get(ORDERS_TARGET, key, MAX_BYTES, TIMEOUT)).reason());
        }
    }

    @Test
    void closingFailsASlowPutAndNeverWritesItsObject() throws InterruptedException {
        var latency = Duration.ofMillis(100);
        var store = InMemoryObjectStore.newStandalone();
        store.slowPuts(latency);
        var slowPut = store.put(ORDERS_TARGET, "claim-checks/orders.large/slow", new byte[] { 1 }, TIMEOUT);

        store.close();

        assertTrue(slowPut.toCompletableFuture().isDone());
        assertEquals(ObjectStoreException.Reason.OTHER, unwrapFailure(slowPut).reason());
        Thread.sleep(latency.multipliedBy(3).toMillis());
        assertEquals(0, store.objectCount());
    }

    @Test
    void keepsNoSlowOperationThatHasSucceededOrTimedOut() {
        var latency = Duration.ofMillis(20);
        var tooShort = Duration.ofMillis(1);
        try (var store = InMemoryObjectStore.newStandalone()) {
            store.slowPuts(latency);
            var succeeding = store.put(ORDERS_TARGET, "claim-checks/orders.large/quick", new byte[] { 1 }, TIMEOUT);
            var timingOut = store.put(ORDERS_TARGET, "claim-checks/orders.large/late", new byte[] { 1 }, tooShort);

            succeeding.toCompletableFuture().join();
            unwrapFailure(timingOut);

            assertEquals(0, store.unfinishedSlowCount());
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void rejectsBlankObjectKeys(String badKey) {
        try (var store = InMemoryObjectStore.newStandalone()) {
            assertThrows(IllegalArgumentException.class,
                    () -> store.put(ORDERS_TARGET, badKey, new byte[] { 1 }, TIMEOUT));
            assertThrows(IllegalArgumentException.class,
                    () -> store.get(ORDERS_TARGET, badKey, MAX_BYTES, TIMEOUT));
        }
    }

    @Test
    void sharesNamedRegistryHandleAcrossFactoryCreateAndCleansUpOnUnregister() {
        String storeId = "shared-test-store";
        var registered = InMemoryObjectStore.register(storeId);
        try {
            assertThrows(IllegalStateException.class, () -> InMemoryObjectStore.register(storeId));

            var factory = new InMemoryObjectStore();
            ObjectStore fromFactory = factory.create(new InMemoryObjectStoreConfig(storeId));
            assertSame(registered, fromFactory);

            byte[] payload = "shared".getBytes(StandardCharsets.UTF_8);
            fromFactory.put(ORDERS_TARGET, "claim-checks/orders.large/s", payload, TIMEOUT).toCompletableFuture().join();
            assertArrayEquals(payload, registered.rawBytes(ORDERS_TARGET.bucketName(), "claim-checks/orders.large/s"));
        } finally {
            InMemoryObjectStore.unregister(storeId);
        }

        assertTrue(registered.isClosed());
    }

    @Test
    void loadsInMemoryObjectStoreThroughKroxyliciousPluginMechanism() {
        var channel = new EmbeddedChannel();
        try {
            var registry = new ServiceBasedPluginFactoryRegistry();
            FilterFactoryContext context = new NettyFilterContext(channel.eventLoop(), registry);

            assertTrue(context.pluginImplementationNames(ObjectStoreFactory.class)
                    .contains("InMemoryObjectStore"));

            ObjectStoreFactory<?> bySimpleName =
                    context.pluginInstance(ObjectStoreFactory.class, "InMemoryObjectStore");
            ObjectStoreFactory<?> byFqcn =
                    context.pluginInstance(ObjectStoreFactory.class, InMemoryObjectStore.class.getName());

            assertInstanceOf(InMemoryObjectStore.class, bySimpleName);
            assertInstanceOf(InMemoryObjectStore.class, byFqcn);

            var configParser = new ConfigParser();
            assertEquals(InMemoryObjectStoreConfig.class,
                    configParser.pluginFactory(ObjectStoreFactory.class).configType("InMemoryObjectStore"));

            var unknown = assertThrows(
                    UnknownPluginInstanceException.class,
                    () -> context.pluginInstance(ObjectStoreFactory.class, "NoSuchObjectStore")
            );
            assertTrue(unknown.getMessage().contains("InMemoryObjectStore"));

            var factory = (InMemoryObjectStore) bySimpleName;
            try (var store = factory.create(null)) {
                assertNotNull(store);
                byte[] bytes = "via-plugin".getBytes(StandardCharsets.UTF_8);
                store.put(ORDERS_TARGET, "claim-checks/orders.large/p", bytes, TIMEOUT).toCompletableFuture().join();
                assertArrayEquals(bytes,
                        store.get(ORDERS_TARGET, "claim-checks/orders.large/p", MAX_BYTES, TIMEOUT).toCompletableFuture().join());
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static ObjectStoreException unwrapFailure(CompletionStage<?> stage) {
        var ex = assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join());
        return assertInstanceOf(ObjectStoreException.class, ex.getCause());
    }
}
