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
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
 * eviction does not occur for a normal number of mappings and topics. A key whose value is still
 * being built is never the one evicted, so the cache can briefly hold more than its capacity, by
 * at most the number of builds in flight.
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
                slot = new CompletableFuture<>();
                entries.put(key, slot);
                builds = true;
                evicted = evictOverCapacity();
            }
        }
        if (evicted != null) {
            LOGGER.info("Evicting cached {} at capacity={}; in-flight operations on it fail retriably",
                    resourceName, capacity);
            closeAsync(evicted);
        }
        return builds ? build(key, slot, factory) : awaitBuild(slot);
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
     * Removes and returns the least recently used built resource when the cache is over capacity,
     * or returns {@code null} when it is not, or when every entry is still being built. Must be
     * called with the monitor held.
     */
    private V evictOverCapacity() {
        if (entries.size() <= capacity) {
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
        return null;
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
