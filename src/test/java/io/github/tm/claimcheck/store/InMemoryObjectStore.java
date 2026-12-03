/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreFailureKind;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Test-only in-memory {@link ObjectStoreFactory} plugin keyed by {@code (bucketName, objectKey)}.
 *
 * <p>Lives exclusively under {@code src/test} so test fault-injection hooks never ship in the
 * production plugin JAR while remaining discoverable through Kroxylicious {@code ServiceLoader}.
 */
@Plugin(configType = InMemoryObjectStoreConfig.class)
public final class InMemoryObjectStore implements ObjectStoreFactory<InMemoryObjectStoreConfig> {

    private static final ConcurrentHashMap<String, Handle> REGISTRY = new ConcurrentHashMap<>();

    public InMemoryObjectStore() {
        // Required by ServiceLoader / Kroxylicious plugin discovery.
    }

    /**
     * Registers a fresh backing {@link Handle} under {@code storeId} for in-VM proxy tests.
     */
    public static Handle register(String storeId) {
        if (storeId == null || storeId.isBlank()) {
            throw new IllegalArgumentException("storeId must not be blank");
        }
        Handle handle = new Handle();
        if (REGISTRY.putIfAbsent(storeId, handle) != null) {
            throw new IllegalStateException("in-memory object store already registered for id: " + storeId);
        }
        return handle;
    }

    /**
     * Removes and closes the registered {@link Handle} for {@code storeId}, if present.
     */
    public static void unregister(String storeId) {
        if (storeId == null) {
            return;
        }
        Handle removed = REGISTRY.remove(storeId);
        if (removed != null) {
            removed.close();
        }
    }

    /**
     * Creates an isolated {@link Handle} not registered in the static test registry.
     */
    public static Handle newStandalone() {
        return new Handle();
    }

    @Override
    public ObjectStore create(InMemoryObjectStoreConfig config) {
        if (config == null || config.storeId() == null) {
            return newStandalone();
        }
        return REGISTRY.computeIfAbsent(config.storeId(), ignored -> new Handle());
    }

    /**
     * Mutable test handle backing an in-memory {@link ObjectStore}, exposing multi-target
     * fault injection, payload corruption, and manual async completion controls.
     */
    public static final class Handle implements ObjectStore {

        private final ConcurrentHashMap<ObjectId, byte[]> objects = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<ObjectId, byte[]> corruptedReads = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<ObjectId, ObjectStoreFailureKind> putKeyFailures = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<ObjectId, ObjectStoreFailureKind> getKeyFailures = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ObjectStoreFailureKind> putBucketFailures = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ObjectStoreFailureKind> getBucketFailures = new ConcurrentHashMap<>();
        private final Queue<ObjectStoreFailureKind> nextPutFailures = new ConcurrentLinkedQueue<>();
        private final Queue<ObjectStoreFailureKind> nextGetFailures = new ConcurrentLinkedQueue<>();
        private final Queue<PendingOp<?>> pendingPuts = new ConcurrentLinkedQueue<>();
        private final Queue<PendingOp<?>> pendingGets = new ConcurrentLinkedQueue<>();

        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicInteger putCount = new AtomicInteger(0);
        private final AtomicInteger getCount = new AtomicInteger(0);

        private volatile ObjectStoreFailureKind globalPutFailure;
        private volatile ObjectStoreFailureKind globalGetFailure;
        private volatile boolean delayPuts;
        private volatile boolean delayGets;

        @Override
        public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value) {
            Objects.requireNonNull(target, "target");
            validateObjectKey(objectKey);
            Objects.requireNonNull(value, "value");

            if (closed.get()) {
                return CompletableFuture.failedStage(
                        new ObjectStoreException(ObjectStoreFailureKind.OTHER, "object store is closed"));
            }

            putCount.incrementAndGet();
            byte[] copy = value.clone();
            ObjectId id = new ObjectId(target.bucketName(), objectKey);

            if (delayPuts) {
                var future = new CompletableFuture<Void>();
                pendingPuts.add(new PendingOp<>(future, () -> executePut(id, copy)));
                if (closed.get()) {
                    failPendingOperations();
                }
                return future;
            }

            return executePutNow(id, copy);
        }

        @Override
        public CompletionStage<byte[]> get(StorageTarget target, String objectKey) {
            Objects.requireNonNull(target, "target");
            validateObjectKey(objectKey);

            if (closed.get()) {
                return CompletableFuture.failedStage(
                        new ObjectStoreException(ObjectStoreFailureKind.OTHER, "object store is closed"));
            }

            getCount.incrementAndGet();
            ObjectId id = new ObjectId(target.bucketName(), objectKey);

            if (delayGets) {
                var future = new CompletableFuture<byte[]>();
                pendingGets.add(new PendingOp<>(future, () -> executeGet(id)));
                if (closed.get()) {
                    failPendingOperations();
                }
                return future;
            }

            return executeGetNow(id);
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            failPendingOperations();
        }

        public boolean isClosed() {
            return closed.get();
        }

        public int objectCount() {
            return objects.size();
        }

        public boolean contains(String bucketName, String objectKey) {
            return objects.containsKey(new ObjectId(bucketName, objectKey));
        }

        public byte[] rawBytes(String bucketName, String objectKey) {
            byte[] stored = objects.get(new ObjectId(bucketName, objectKey));
            return stored != null ? stored.clone() : null;
        }

        public int putCount() {
            return putCount.get();
        }

        public int getCount() {
            return getCount.get();
        }

        public void failAllPuts(ObjectStoreFailureKind kind) {
            this.globalPutFailure = kind;
        }

        public void failAllGets(ObjectStoreFailureKind kind) {
            this.globalGetFailure = kind;
        }

        public void failPutForBucket(String bucketName, ObjectStoreFailureKind kind) {
            Objects.requireNonNull(bucketName, "bucketName");
            if (kind == null) {
                putBucketFailures.remove(bucketName);
            } else {
                putBucketFailures.put(bucketName, kind);
            }
        }

        public void failGetForBucket(String bucketName, ObjectStoreFailureKind kind) {
            Objects.requireNonNull(bucketName, "bucketName");
            if (kind == null) {
                getBucketFailures.remove(bucketName);
            } else {
                getBucketFailures.put(bucketName, kind);
            }
        }

        public void failPut(String bucketName, String objectKey, ObjectStoreFailureKind kind) {
            ObjectId id = new ObjectId(bucketName, objectKey);
            if (kind == null) {
                putKeyFailures.remove(id);
            } else {
                putKeyFailures.put(id, kind);
            }
        }

        public void failGet(String bucketName, String objectKey, ObjectStoreFailureKind kind) {
            ObjectId id = new ObjectId(bucketName, objectKey);
            if (kind == null) {
                getKeyFailures.remove(id);
            } else {
                getKeyFailures.put(id, kind);
            }
        }

        public void failNextPut(ObjectStoreFailureKind kind) {
            nextPutFailures.add(Objects.requireNonNull(kind, "kind"));
        }

        public void failNextGet(ObjectStoreFailureKind kind) {
            nextGetFailures.add(Objects.requireNonNull(kind, "kind"));
        }

        public void corrupt(String bucketName, String objectKey, byte[] corruptedBytes) {
            ObjectId id = new ObjectId(bucketName, objectKey);
            corruptedReads.put(id, Objects.requireNonNull(corruptedBytes, "corruptedBytes").clone());
        }

        /**
         * Test fault-injection helper simulating an expired or externally removed object (404).
         */
        public void removeObject(String bucketName, String objectKey) {
            ObjectId id = new ObjectId(bucketName, objectKey);
            objects.remove(id);
            corruptedReads.remove(id);
        }

        public void delayPuts(boolean delay) {
            this.delayPuts = delay;
        }

        public void delayGets(boolean delay) {
            this.delayGets = delay;
        }

        public boolean completeNextPendingPut() {
            PendingOp<?> pending = pendingPuts.poll();
            if (pending == null) {
                return false;
            }
            pending.run();
            return true;
        }

        public boolean completeNextPendingGet() {
            PendingOp<?> pending = pendingGets.poll();
            if (pending == null) {
                return false;
            }
            pending.run();
            return true;
        }

        public int pendingPutCount() {
            return pendingPuts.size();
        }

        public int pendingGetCount() {
            return pendingGets.size();
        }

        public void clearFaults() {
            globalPutFailure = null;
            globalGetFailure = null;
            putBucketFailures.clear();
            getBucketFailures.clear();
            putKeyFailures.clear();
            getKeyFailures.clear();
            nextPutFailures.clear();
            nextGetFailures.clear();
            corruptedReads.clear();
        }

        private CompletionStage<Void> executePutNow(ObjectId id, byte[] copy) {
            try {
                executePut(id, copy);
                return CompletableFuture.completedStage(null);
            } catch (ObjectStoreException e) {
                return CompletableFuture.failedStage(e);
            }
        }

        private Void executePut(ObjectId id, byte[] copy) {
            ObjectStoreFailureKind failure = resolvePutFailure(id);
            if (failure != null) {
                throw new ObjectStoreException(failure, "injected put failure: " + failure);
            }
            objects.put(id, copy);
            return null;
        }

        private CompletionStage<byte[]> executeGetNow(ObjectId id) {
            try {
                return CompletableFuture.completedStage(executeGet(id));
            } catch (ObjectStoreException e) {
                return CompletableFuture.failedStage(e);
            }
        }

        private byte[] executeGet(ObjectId id) {
            ObjectStoreFailureKind failure = resolveGetFailure(id);
            if (failure != null) {
                throw new ObjectStoreException(failure, "injected get failure: " + failure);
            }
            byte[] corrupted = corruptedReads.get(id);
            if (corrupted != null) {
                return corrupted.clone();
            }
            byte[] stored = objects.get(id);
            if (stored == null) {
                throw new ObjectStoreException(ObjectStoreFailureKind.NOT_FOUND, "object not found");
            }
            return stored.clone();
        }

        private ObjectStoreFailureKind resolvePutFailure(ObjectId id) {
            ObjectStoreFailureKind oneShot = nextPutFailures.poll();
            if (oneShot != null) {
                return oneShot;
            }
            ObjectStoreFailureKind keyFailure = putKeyFailures.get(id);
            if (keyFailure != null) {
                return keyFailure;
            }
            ObjectStoreFailureKind bucketFailure = putBucketFailures.get(id.bucketName());
            if (bucketFailure != null) {
                return bucketFailure;
            }
            return globalPutFailure;
        }

        private ObjectStoreFailureKind resolveGetFailure(ObjectId id) {
            ObjectStoreFailureKind oneShot = nextGetFailures.poll();
            if (oneShot != null) {
                return oneShot;
            }
            ObjectStoreFailureKind keyFailure = getKeyFailures.get(id);
            if (keyFailure != null) {
                return keyFailure;
            }
            ObjectStoreFailureKind bucketFailure = getBucketFailures.get(id.bucketName());
            if (bucketFailure != null) {
                return bucketFailure;
            }
            return globalGetFailure;
        }

        private void failPendingOperations() {
            var closedEx = new ObjectStoreException(ObjectStoreFailureKind.OTHER, "object store is closed");
            PendingOp<?> pending;
            while ((pending = pendingPuts.poll()) != null) {
                pending.future.completeExceptionally(closedEx);
            }
            while ((pending = pendingGets.poll()) != null) {
                pending.future.completeExceptionally(closedEx);
            }
        }

        private static void validateObjectKey(String objectKey) {
            if (objectKey == null || objectKey.isBlank()) {
                throw new IllegalArgumentException("objectKey must not be blank");
            }
        }
    }

    private record ObjectId(String bucketName, String objectKey) {
    }

    private static final class PendingOp<T> {
        private final CompletableFuture<T> future;
        private final java.util.function.Supplier<T> action;

        private PendingOp(CompletableFuture<T> future, java.util.function.Supplier<T> action) {
            this.future = future;
            this.action = action;
        }

        private void run() {
            try {
                future.complete(action.get());
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        }
    }
}
