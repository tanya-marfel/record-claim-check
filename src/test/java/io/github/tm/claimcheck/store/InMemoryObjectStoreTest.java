/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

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
import io.github.tm.claimcheck.spi.ObjectStoreFailureKind;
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
    void objectStoreExceptionRequiresFailureKind() {
        assertThrows(NullPointerException.class, () -> new ObjectStoreException(null, "bad"));
        var ex = new ObjectStoreException(ObjectStoreFailureKind.TIMEOUT, "timed out");
        assertEquals(ObjectStoreFailureKind.TIMEOUT, ex.kind());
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
            store.put(ORDERS_TARGET, sharedKey, ordersPayload).toCompletableFuture().join();
            store.put(PAYMENTS_TARGET, sharedKey, paymentsPayload).toCompletableFuture().join();

            assertEquals(2, store.objectCount());
            assertArrayEquals(ordersPayload, store.get(ORDERS_TARGET, sharedKey).toCompletableFuture().join());
            assertArrayEquals(paymentsPayload, store.get(PAYMENTS_TARGET, sharedKey).toCompletableFuture().join());

            // Overwriting the same bucket + key does not create a second object.
            byte[] updated = "orders-payload-v2".getBytes(StandardCharsets.UTF_8);
            store.put(ORDERS_TARGET, sharedKey, updated).toCompletableFuture().join();

            assertEquals(2, store.objectCount());
            assertArrayEquals(updated, store.get(ORDERS_TARGET, sharedKey).toCompletableFuture().join());
            assertArrayEquals(paymentsPayload, store.get(PAYMENTS_TARGET, sharedKey).toCompletableFuture().join());
        }
    }

    @Test
    void copiesBytesDefensivelyOnPutAndGet() {
        byte[] original = new byte[] { 1, 2, 3, 4 };
        String key = "claim-checks/orders.large/abcd";

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.put(ORDERS_TARGET, key, original).toCompletableFuture().join();
            original[0] = 99;

            byte[] downloaded = store.get(ORDERS_TARGET, key).toCompletableFuture().join();
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, downloaded);

            downloaded[1] = 88;
            assertArrayEquals(new byte[] { 1, 2, 3, 4 },
                    store.get(ORDERS_TARGET, key).toCompletableFuture().join());
        }
    }

    @Test
    void missingObjectFailsWithNotFound() {
        try (var store = InMemoryObjectStore.newStandalone()) {
            ObjectStoreException ex = unwrapFailure(store.get(ORDERS_TARGET, "claim-checks/orders.large/missing"));
            assertEquals(ObjectStoreFailureKind.NOT_FOUND, ex.kind());
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreFailureKind.class)
    void supportsInjectingEveryFailureKindForPutAndGet(ObjectStoreFailureKind kind) {
        String key = "claim-checks/orders.large/key";
        byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.failPut(ORDERS_TARGET.bucketName(), key, kind);
            assertEquals(kind, unwrapFailure(store.put(ORDERS_TARGET, key, payload)).kind());
            assertFalse(store.contains(ORDERS_TARGET.bucketName(), key));

            // Other bucket is unaffected by key-scoped fault.
            store.put(PAYMENTS_TARGET, key, payload).toCompletableFuture().join();
            assertTrue(store.contains(PAYMENTS_TARGET.bucketName(), key));

            store.clearFaults();
            store.put(ORDERS_TARGET, key, payload).toCompletableFuture().join();

            store.failGetForBucket(ORDERS_TARGET.bucketName(), kind);
            assertEquals(kind, unwrapFailure(store.get(ORDERS_TARGET, key)).kind());
            assertArrayEquals(payload, store.get(PAYMENTS_TARGET, key).toCompletableFuture().join());
        }
    }

    @Test
    void supportsOneShotFailuresCorruptionAndSimulatedRemoval() {
        String key = "claim-checks/orders.large/digest";
        byte[] payload = "original-bytes".getBytes(StandardCharsets.UTF_8);
        byte[] corrupted = "corrupted-bytes".getBytes(StandardCharsets.UTF_8);

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.failNextPut(ObjectStoreFailureKind.THROTTLED_OR_UNAVAILABLE);
            assertEquals(ObjectStoreFailureKind.THROTTLED_OR_UNAVAILABLE,
                    unwrapFailure(store.put(ORDERS_TARGET, key, payload)).kind());
            // Next put succeeds.
            store.put(ORDERS_TARGET, key, payload).toCompletableFuture().join();

            store.failNextGet(ObjectStoreFailureKind.ACCESS_DENIED);
            assertEquals(ObjectStoreFailureKind.ACCESS_DENIED,
                    unwrapFailure(store.get(ORDERS_TARGET, key)).kind());
            // Next get succeeds.
            assertArrayEquals(payload, store.get(ORDERS_TARGET, key).toCompletableFuture().join());

            // Corrupt returned bytes without altering stored object existence.
            store.corrupt(ORDERS_TARGET.bucketName(), key, corrupted);
            assertArrayEquals(corrupted, store.get(ORDERS_TARGET, key).toCompletableFuture().join());

            store.clearFaults();
            assertArrayEquals(payload, store.get(ORDERS_TARGET, key).toCompletableFuture().join());

            // Simulate expired/missing object.
            store.removeObject(ORDERS_TARGET.bucketName(), key);
            assertEquals(ObjectStoreFailureKind.NOT_FOUND,
                    unwrapFailure(store.get(ORDERS_TARGET, key)).kind());
        }
    }

    @Test
    void supportsIncompleteAsyncStagesAndFailsPendingOnClose() {
        String key = "claim-checks/orders.large/async";
        byte[] payload = "async-bytes".getBytes(StandardCharsets.UTF_8);

        try (var store = InMemoryObjectStore.newStandalone()) {
            store.delayPuts(true);
            store.delayGets(true);

            CompletionStage<Void> putStage = store.put(ORDERS_TARGET, key, payload);
            assertFalse(putStage.toCompletableFuture().isDone());
            assertEquals(1, store.pendingPutCount());

            assertTrue(store.completeNextPendingPut());
            assertTrue(putStage.toCompletableFuture().isDone());
            putStage.toCompletableFuture().join();

            CompletionStage<byte[]> getStage = store.get(ORDERS_TARGET, key);
            assertFalse(getStage.toCompletableFuture().isDone());
            assertEquals(1, store.pendingGetCount());

            assertTrue(store.completeNextPendingGet());
            assertArrayEquals(payload, getStage.toCompletableFuture().join());

            // Closing the store fails any still-pending operations and rejects new ones.
            CompletionStage<byte[]> pendingOnClose = store.get(ORDERS_TARGET, key);
            assertFalse(pendingOnClose.toCompletableFuture().isDone());

            store.close();
            store.close(); // idempotent
            assertTrue(store.isClosed());

            assertEquals(ObjectStoreFailureKind.OTHER, unwrapFailure(pendingOnClose).kind());
            assertEquals(ObjectStoreFailureKind.OTHER,
                    unwrapFailure(store.put(ORDERS_TARGET, key, payload)).kind());
            assertEquals(ObjectStoreFailureKind.OTHER,
                    unwrapFailure(store.get(ORDERS_TARGET, key)).kind());
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void rejectsBlankObjectKeys(String badKey) {
        try (var store = InMemoryObjectStore.newStandalone()) {
            assertThrows(IllegalArgumentException.class,
                    () -> store.put(ORDERS_TARGET, badKey, new byte[] { 1 }));
            assertThrows(IllegalArgumentException.class,
                    () -> store.get(ORDERS_TARGET, badKey));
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
            fromFactory.put(ORDERS_TARGET, "claim-checks/orders.large/s", payload).toCompletableFuture().join();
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

            UnknownPluginInstanceException unknown = assertThrows(
                    UnknownPluginInstanceException.class,
                    () -> context.pluginInstance(ObjectStoreFactory.class, "NoSuchObjectStore")
            );
            assertTrue(unknown.getMessage().contains("InMemoryObjectStore"));

            InMemoryObjectStore factory = (InMemoryObjectStore) bySimpleName;
            try (ObjectStore store = factory.create(null)) {
                assertNotNull(store);
                byte[] bytes = "via-plugin".getBytes(StandardCharsets.UTF_8);
                store.put(ORDERS_TARGET, "claim-checks/orders.large/p", bytes).toCompletableFuture().join();
                assertArrayEquals(bytes,
                        store.get(ORDERS_TARGET, "claim-checks/orders.large/p").toCompletableFuture().join());
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static ObjectStoreException unwrapFailure(CompletionStage<?> stage) {
        CompletionException ex = assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join());
        return assertInstanceOf(ObjectStoreException.class, ex.getCause());
    }
}
