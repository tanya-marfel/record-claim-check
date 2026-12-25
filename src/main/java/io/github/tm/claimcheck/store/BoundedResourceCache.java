/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

/**
 * Size-bounded, least-recently-used cache of {@link AutoCloseable} resources that closes entries
 * when they are evicted and when the cache itself is closed (ADR 0007, ADR 0009).
 *
 * <p>The map is guarded by a short critical section rather than a lock-free structure: a hash
 * lookup and, on a miss, reserving the key. A new value is built outside that section, on the
 * thread that asked, so a slow build holds up only callers that want the same key; they share that
 * one build, which keeps a single client or credentials provider from being built twice. A lookup
 * of any other key waits for nothing, and neither does a warm one.
 *
 * <p>Eviction closes a resource that may still have operations in flight. Those operations fail,
 * and the filter maps the failure to a retriable error rather than to missing or incorrect data
 * (ADR 0004), so eviction degrades throughput but never correctness. Capacities are sized so that
 * eviction does not occur for a normal number of mappings and topics.
 *
 * <p>The cache holds at most {@code capacity} entries at every moment, counting the keys still
 * being built, so the AWS clients and refreshing credentials providers it keeps alive stay within
 * the bound at all times rather than only once builds settle. A key being built is never the one
 * evicted, because its builder would otherwise hand its caller a resource this cache had already
 * closed. A cache whose every slot is being built therefore has no room to give, and refuses a new
 * key retriably rather than growing past the bound: it sheds instead of accumulating. That refusal
 * needs more keys being built at once than the cache can hold, which the capacities configured for
 * regions and sessions put far beyond the number of threads that build on this path.
 *
 * <p>Closing an AWS client tears down its connection pool and blocks while it does, so eviction
 * hands the close to {@code closer} rather than running it on the thread that happened to ask for
 * the next resource, which on this path is a proxy event loop (ADR 0007). Only a {@code closer}
 * that has stopped accepting work makes the caller close inline, because dropping the resource
 * instead would leak it. {@link #close()} is the shutdown path and closes on the calling thread,
 * except for a value still being built, which is closed by the thread that finishes building it.
 *
 * @param <K> cache key type
 * @param <V> cached resource type
 */
final class BoundedResourceCache<K, V extends AutoCloseable> implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(BoundedResourceCache.class);

    private static final int INITIAL_ENTRIES = 16;
    private static final float LOAD_FACTOR = 0.75f;
    private static final boolean LEAST_RECENTLY_USED_ORDER = true;

    private final String resourceName;
    private final int capacity;
    private final Executor closer;
    private final Map<K, CompletableFuture<V>> entries;

    private boolean closed;

    /**
     * @param closer runs the close of an evicted resource away from the calling thread
     */
    BoundedResourceCache(String resourceName, int capacity, Executor closer) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.resourceName = Objects.requireNonNull(resourceName, "resourceName");
        this.capacity = capacity;
        this.closer = Objects.requireNonNull(closer, "closer");
        this.entries = new LinkedHashMap<>(INITIAL_ENTRIES, LOAD_FACTOR, LEAST_RECENTLY_USED_ORDER);
    }

    /**
     * Returns the resource cached under {@code key}, building it with {@code factory} on first use.
     * The first caller builds on its own thread; callers that arrive for the same key meanwhile
     * wait for that build instead of repeating it.
     *
     * @throws IllegalStateException if the cache has been closed
     * @throws ObjectStoreException retriably if the cache is full and every entry in it is still
     *         being built, so that no slot can be freed for {@code key}
     * @throws RuntimeException whatever the factory threw, to the builder and to every caller that
     *         waited on it; the key is then not cached, so the next call builds again
     */
    V get(K key, Function<K, V> factory) {
        Objects.requireNonNull(key, "key");
        CompletableFuture<V> slot;
        var builds = false;
        V evicted = null;
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException(resourceName + " cache is closed");
            }
            slot = entries.get(key);
            if (slot == null) {
                evicted = freeSlotForNewKey();
                slot = new CompletableFuture<>();
                entries.put(key, slot);
                builds = true;
            }
        }
        if (evicted != null) {
            LOGGER.info("Evicting cached {} at capacity={}; in-flight operations on it fail retriably",
                    resourceName, capacity);
            closeAsync(evicted);
        }
        return builds ? build(key, slot, factory) : awaitBuild(slot);
    }

    /**
     * As {@link #get(Object, Function)}, but runs {@code beforeEviction} first when adding
     * {@code key} would evict an entry, so that a key which cannot be built costs nothing already
     * cached. It runs on the calling thread and outside the critical section, so no other lookup
     * waits for it.
     *
     * @throws RuntimeException whatever {@code beforeEviction} threw, with the cache unchanged
     */
    V get(K key, Function<K, V> factory, Consumer<K> beforeEviction) {
        Objects.requireNonNull(key, "key");
        if (wouldEvict(key)) {
            beforeEviction.accept(key);
        }
        return get(key, factory);
    }

    private synchronized boolean wouldEvict(K key) {
        return !closed && !entries.containsKey(key) && entries.size() >= capacity;
    }

    private V build(K key, CompletableFuture<V> slot, Function<K, V> factory) {
        V value;
        try {
            value = Objects.requireNonNull(factory.apply(key), resourceName + " factory returned null");
        } catch (RuntimeException | Error failure) {
            abandon(key, slot);
            slot.completeExceptionally(failure);
            throw failure;
        }
        slot.complete(value);
        return value;
    }

    /**
     * Drops a reservation whose build failed, before the failure is published, so that a caller
     * who sees it and retries finds the key free to build again.
     */
    private synchronized void abandon(K key, CompletableFuture<V> slot) {
        entries.remove(key, slot);
    }

    private V awaitBuild(CompletableFuture<V> slot) {
        try {
            return slot.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException failure) {
                throw failure;
            }
            if (e.getCause() instanceof Error failure) {
                throw failure;
            }
            throw e;
        }
    }

    /**
     * Makes room for one more key, returning the resource that left the cache so that the caller
     * can close it outside the monitor, or {@code null} when the cache is not yet full. Must be
     * called with the monitor held.
     *
     * @throws ObjectStoreException retriably when the cache is full and every entry is still being
     *         built, since evicting one of those would close a resource its builder is about to
     *         hand to a caller, and admitting another would put the cache over its bound
     */
    private V freeSlotForNewKey() {
        if (entries.size() < capacity) {
            return null;
        }
        var candidates = entries.entrySet().iterator();
        while (candidates.hasNext()) {
            var built = candidates.next().getValue().getNow(null);
            if (built != null) {
                candidates.remove();
                return built;
            }
        }
        throw new ObjectStoreException(
                Reason.THROTTLED_OR_UNAVAILABLE,
                resourceName + " cache is full at capacity=" + capacity
                        + " with every entry still being built");
    }

    /**
     * Returns the number of cached resources, counting those still being built.
     */
    synchronized int size() {
        return entries.size();
    }

    @Override
    public void close() {
        List<CompletableFuture<V>> toClose;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            toClose = new ArrayList<>(entries.values());
            entries.clear();
        }
        toClose.forEach(slot -> slot.thenAccept(this::closeQuietly));
    }

    /**
     * Hands the close to {@code closer}. A {@code closer} that rejects it is already saturated, and
     * dropping the resource would leak a connection pool, so the calling thread pays the close.
     */
    private void closeAsync(V value) {
        try {
            closer.execute(() -> closeQuietly(value));
        } catch (RejectedExecutionException e) {
            LOGGER.warn("Cleanup executor rejected closing an evicted {}; closing on the calling thread",
                    resourceName);
            closeQuietly(value);
        }
    }

    /**
     * Closes {@code value}, logging a failure rather than propagating it so that it cannot mask the
     * operation that triggered the close.
     */
    private void closeQuietly(V value) {
        try {
            value.close();
        } catch (Exception e) {
            LOGGER.warn("Failed to close cached {}: {}", resourceName, e.getClass().getSimpleName());
        }
    }
}
