/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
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
        var handle = new Handle();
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
        private final ConcurrentHashMap<ObjectId, ObjectStoreException.Reason> putKeyFailures = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<ObjectId, ObjectStoreException.Reason> getKeyFailures = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ObjectStoreException.Reason> putBucketFailures = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, ObjectStoreException.Reason> getBucketFailures = new ConcurrentHashMap<>();
        private final Queue<ObjectStoreException.Reason> nextPutFailures = new ConcurrentLinkedQueue<>();
        private final Queue<ObjectStoreException.Reason> nextGetFailures = new ConcurrentLinkedQueue<>();
        private final Queue<PendingOp<?>> pendingPuts = new ConcurrentLinkedQueue<>();
        private final Queue<PendingOp<?>> pendingGets = new ConcurrentLinkedQueue<>();
        private final Queue<PendingOp<?>> slowOperations = new ConcurrentLinkedQueue<>();

        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicInteger putCount = new AtomicInteger(0);
        private final AtomicInteger getCount = new AtomicInteger(0);

        private volatile ObjectStoreException.Reason globalPutFailure;
        private volatile ObjectStoreException.Reason globalGetFailure;
        private volatile boolean delayPuts;
        private volatile boolean delayGets;
        private volatile Duration putLatency;
        private final ConcurrentHashMap<ObjectId, Duration> getLatencies = new ConcurrentHashMap<>();
        private final Queue<Duration> timeouts = new ConcurrentLinkedQueue<>();

        @Override
        public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value, Duration timeout) {
            Objects.requireNonNull(target, "target");
            validateObjectKey(objectKey);
            Objects.requireNonNull(value, "value");
            requirePositive(timeout);

            if (closed.get()) {
                return CompletableFuture.failedStage(
                        new ObjectStoreException(ObjectStoreException.Reason.OTHER, "object store is closed"));
            }

            putCount.incrementAndGet();
            timeouts.add(timeout);
            byte[] copy = value.clone();
            var id = new ObjectId(target.bucketName(), objectKey);

            var latency = putLatency;
            if (latency != null) {
                return after(latency, timeout, () -> executePut(id, copy));
            }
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
        public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes, Duration timeout) {
            Objects.requireNonNull(target, "target");
            validateObjectKey(objectKey);
            if (maxBytes < 0) {
                throw new IllegalArgumentException("maxBytes must not be negative");
            }
            requirePositive(timeout);

            if (closed.get()) {
                return CompletableFuture.failedStage(
                        new ObjectStoreException(ObjectStoreException.Reason.OTHER, "object store is closed"));
            }

            getCount.incrementAndGet();
            timeouts.add(timeout);
            var id = new ObjectId(target.bucketName(), objectKey);

            var latency = getLatencies.get(id);
            if (latency != null) {
                return after(latency, timeout, () -> executeGet(id, maxBytes));
            }
            if (delayGets) {
                var future = new CompletableFuture<byte[]>();
                pendingGets.add(new PendingOp<>(future, () -> executeGet(id, maxBytes)));
                if (closed.get()) {
                    failPendingOperations();
                }
                return future;
            }

            return executeGetNow(id, maxBytes);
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

        public void failAllPuts(ObjectStoreException.Reason reason) {
            this.globalPutFailure = reason;
        }

        public void failAllGets(ObjectStoreException.Reason reason) {
            this.globalGetFailure = reason;
        }

        public void failPutForBucket(String bucketName, ObjectStoreException.Reason reason) {
            Objects.requireNonNull(bucketName, "bucketName");
            if (reason == null) {
                putBucketFailures.remove(bucketName);
            } else {
                putBucketFailures.put(bucketName, reason);
            }
        }

        public void failGetForBucket(String bucketName, ObjectStoreException.Reason reason) {
            Objects.requireNonNull(bucketName, "bucketName");
            if (reason == null) {
                getBucketFailures.remove(bucketName);
            } else {
                getBucketFailures.put(bucketName, reason);
            }
        }

        public void failPut(String bucketName, String objectKey, ObjectStoreException.Reason reason) {
            var id = new ObjectId(bucketName, objectKey);
            if (reason == null) {
                putKeyFailures.remove(id);
            } else {
                putKeyFailures.put(id, reason);
            }
        }

        public void failGet(String bucketName, String objectKey, ObjectStoreException.Reason reason) {
            var id = new ObjectId(bucketName, objectKey);
            if (reason == null) {
                getKeyFailures.remove(id);
            } else {
                getKeyFailures.put(id, reason);
            }
        }

        public void failNextPut(ObjectStoreException.Reason reason) {
            nextPutFailures.add(Objects.requireNonNull(reason, "reason"));
        }

        public void failNextGet(ObjectStoreException.Reason reason) {
            nextGetFailures.add(Objects.requireNonNull(reason, "reason"));
        }

        public void corrupt(String bucketName, String objectKey, byte[] corruptedBytes) {
            var id = new ObjectId(bucketName, objectKey);
            corruptedReads.put(id, Objects.requireNonNull(corruptedBytes, "corruptedBytes").clone());
        }

        /**
         * Test fault-injection helper simulating an expired or externally removed object (404).
         */
        public void removeObject(String bucketName, String objectKey) {
            var id = new ObjectId(bucketName, objectKey);
            objects.remove(id);
            corruptedReads.remove(id);
        }

        public void delayPuts(boolean delay) {
            this.delayPuts = delay;
        }

        public void delayGets(boolean delay) {
            this.delayGets = delay;
        }

        public void slowPuts(Duration latency) {
            this.putLatency = Objects.requireNonNull(latency, "latency");
        }

        public void slowGet(String bucketName, String objectKey, Duration latency) {
            getLatencies.put(new ObjectId(bucketName, objectKey), Objects.requireNonNull(latency, "latency"));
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

        public void timeOutPendingOperations() {
            failPending(new ObjectStoreException(ObjectStoreException.Reason.TIMEOUT, "injected timeout"));
        }

        /**
         * The timeout of every operation so far, in the order the operations started.
         */
        public List<Duration> timeouts() {
            return new ArrayList<>(timeouts);
        }

        public int pendingPutCount() {
            return pendingPuts.size();
        }

        public int pendingGetCount() {
            return pendingGets.size();
        }

        public int unfinishedSlowCount() {
            return slowOperations.size();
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
            putLatency = null;
            getLatencies.clear();
        }

        private <T> CompletionStage<T> after(Duration latency, Duration timeout, Supplier<T> action) {
            var pending = new PendingOp<>(new CompletableFuture<T>(), action);
            slowOperations.add(pending);
            var forgottenOnceDone = pending.future.whenComplete((result, failure) -> slowOperations.remove(pending));
            if (closed.get()) {
                failPendingOperations();
            }
            if (latency.compareTo(timeout) > 0) {
                var timedOut = new ObjectStoreException(ObjectStoreException.Reason.TIMEOUT, "slower than timeout");
                CompletableFuture.delayedExecutor(timeout.toMillis(), TimeUnit.MILLISECONDS)
                        .execute(() -> pending.fail(timedOut));
            } else {
                CompletableFuture.delayedExecutor(latency.toMillis(), TimeUnit.MILLISECONDS).execute(pending::run);
            }
            return forgottenOnceDone;
        }

        private static void requirePositive(Duration timeout) {
            if (timeout == null || timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("timeout must be positive");
            }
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
            ObjectStoreException.Reason failure = resolvePutFailure(id);
            if (failure != null) {
                throw new ObjectStoreException(failure, "injected put failure: " + failure);
            }
            objects.put(id, copy);
            return null;
        }

        private CompletionStage<byte[]> executeGetNow(ObjectId id, long maxBytes) {
            try {
                return CompletableFuture.completedStage(executeGet(id, maxBytes));
            } catch (ObjectStoreException e) {
                return CompletableFuture.failedStage(e);
            }
        }

        private byte[] executeGet(ObjectId id, long maxBytes) {
            ObjectStoreException.Reason failure = resolveGetFailure(id);
            if (failure != null) {
                throw new ObjectStoreException(failure, "injected get failure: " + failure);
            }
            byte[] corrupted = corruptedReads.get(id);
            if (corrupted != null) {
                return bounded(corrupted, maxBytes);
            }
            byte[] stored = objects.get(id);
            if (stored == null) {
                throw new ObjectStoreException(ObjectStoreException.Reason.NOT_FOUND, "object not found");
            }
            return bounded(stored, maxBytes);
        }

        /**
         * Enforces the caller's size bound as a real store does, so tests of the fetch path see
         * the same failure when an object is larger than the record's envelope claims.
         */
        private byte[] bounded(byte[] bytes, long maxBytes) {
            if (bytes.length > maxBytes) {
                throw new ObjectStoreException(ObjectStoreException.Reason.OTHER,
                        "stored object exceeds maxBytes=" + maxBytes);
            }
            return bytes.clone();
        }

        private ObjectStoreException.Reason resolvePutFailure(ObjectId id) {
            ObjectStoreException.Reason oneShot = nextPutFailures.poll();
            if (oneShot != null) {
                return oneShot;
            }
            ObjectStoreException.Reason keyFailure = putKeyFailures.get(id);
            if (keyFailure != null) {
                return keyFailure;
            }
            ObjectStoreException.Reason bucketFailure = putBucketFailures.get(id.bucketName());
            if (bucketFailure != null) {
                return bucketFailure;
            }
            return globalPutFailure;
        }

        private ObjectStoreException.Reason resolveGetFailure(ObjectId id) {
            ObjectStoreException.Reason oneShot = nextGetFailures.poll();
            if (oneShot != null) {
                return oneShot;
            }
            ObjectStoreException.Reason keyFailure = getKeyFailures.get(id);
            if (keyFailure != null) {
                return keyFailure;
            }
            ObjectStoreException.Reason bucketFailure = getBucketFailures.get(id.bucketName());
            if (bucketFailure != null) {
                return bucketFailure;
            }
            return globalGetFailure;
        }

        private void failPendingOperations() {
            failPending(new ObjectStoreException(ObjectStoreException.Reason.OTHER, "object store is closed"));
        }

        private void failPending(ObjectStoreException failure) {
            var waiting = new ArrayList<PendingOp<?>>();
            moveAll(pendingPuts, waiting);
            moveAll(pendingGets, waiting);
            moveAll(slowOperations, waiting);
            waiting.forEach(pending -> pending.fail(failure));
        }

        private static void moveAll(Queue<PendingOp<?>> source, List<PendingOp<?>> destination) {
            for (var pending = source.poll(); pending != null; pending = source.poll()) {
                destination.add(pending);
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
        private final Supplier<T> action;

        private PendingOp(CompletableFuture<T> future, Supplier<T> action) {
            this.future = future;
            this.action = action;
        }

        private synchronized void run() {
            if (future.isDone()) {
                return;
            }
            try {
                future.complete(action.get());
            } catch (Throwable t) {
                future.completeExceptionally(t);
            }
        }

        private synchronized void fail(Throwable failure) {
            future.completeExceptionally(failure);
        }
    }
}
