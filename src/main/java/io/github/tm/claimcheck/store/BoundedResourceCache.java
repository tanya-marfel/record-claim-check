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
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Size-bounded, least-recently-used cache of {@link AutoCloseable} resources that closes entries
 * when they are evicted and when the cache itself is closed (ADR 0007, ADR 0009).
 *
 * <p>Lookups are guarded by a short critical section rather than a lock-free structure: the body
 * is a hash lookup, and entries are created only on first use. Creation of a new value runs under
 * the lock, on the thread that asked, which keeps a single client or credentials provider from
 * being built twice for the same key. A first use therefore waits for its build, and so does every
 * other lookup until it finishes; a warm lookup creates and waits for nothing.
 *
 * <p>Eviction closes a resource that may still have operations in flight. Those operations fail,
 * and the filter maps the failure to a retriable error rather than to missing or incorrect data
 * (ADR 0004), so eviction degrades throughput but never correctness. Capacities are sized so that
 * eviction does not occur for a normal number of mappings and topics.
 *
 * <p>Closing an AWS client tears down its connection pool and blocks while it does, so eviction
 * hands the close to {@code closer} rather than running it on the thread that happened to ask for
 * the next resource, which on this path is a proxy event loop (ADR 0007). Only a {@code closer}
 * that has stopped accepting work makes the caller close inline, because dropping the resource
 * instead would leak it. {@link #close()} is the shutdown path and closes on the calling thread.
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
    private final Map<K, V> entries;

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
     * Returns the resource cached under {@code key}, creating it with {@code factory} on first use.
     *
     * @throws IllegalStateException if the cache has been closed
     */
    V get(K key, Function<K, V> factory) {
        Objects.requireNonNull(key, "key");
        V evicted = null;
        V value;
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException(resourceName + " cache is closed");
            }
            value = entries.get(key);
            if (value == null) {
                value = create(key, factory);
                evicted = evictOverCapacity();
            }
        }
        if (evicted != null) {
            LOGGER.info("Evicting cached {} at capacity={}; in-flight operations on it fail retriably",
                    resourceName, capacity);
            closeAsync(evicted);
        }
        return value;
    }

    private V create(K key, Function<K, V> factory) {
        var value = Objects.requireNonNull(factory.apply(key), resourceName + " factory returned null");
        entries.put(key, value);
        return value;
    }

    /**
     * Removes and returns the least recently used resource when the cache is over capacity, or
     * returns {@code null} when it is not. Must be called with the monitor held.
     */
    private V evictOverCapacity() {
        if (entries.size() <= capacity) {
            return null;
        }
        var eldest = entries.entrySet().iterator();
        var evicted = eldest.next().getValue();
        eldest.remove();
        return evicted;
    }

    /**
     * Returns the number of cached resources.
     */
    synchronized int size() {
        return entries.size();
    }

    @Override
    public void close() {
        List<V> toClose;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            toClose = new ArrayList<>(entries.values());
            entries.clear();
        }
        toClose.forEach(this::closeQuietly);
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
