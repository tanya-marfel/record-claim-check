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
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Size-bounded, least-recently-used cache of {@link AutoCloseable} resources that closes entries
 * when they are evicted and when the cache itself is closed (ADR 0007, ADR 0009).
 *
 * <p>Lookups are guarded by a short critical section rather than a lock-free structure: the body
 * is a hash lookup, and entries are created only on first use, so a filter thread never waits on
 * I/O here. Creation of a new value does run under the lock, which keeps a single client or
 * credentials provider from being built twice for the same key.
 *
 * <p>Eviction closes a resource that may still have operations in flight. Those operations fail,
 * and the filter maps the failure to a retriable error rather than to missing or incorrect data
 * (ADR 0004), so eviction degrades throughput but never correctness. Capacities are sized so that
 * eviction does not occur for a normal number of mappings and topics.
 *
 * @param <K> cache key type
 * @param <V> cached resource type
 */
final class BoundedResourceCache<K, V extends AutoCloseable> implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(BoundedResourceCache.class);

    private final String resourceName;
    private final int capacity;
    private final Map<K, V> entries;

    private boolean closed;

    BoundedResourceCache(String resourceName, int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.resourceName = Objects.requireNonNull(resourceName, "resourceName");
        this.capacity = capacity;
        this.entries = new LinkedHashMap<>(16, 0.75f, true);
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
                value = Objects.requireNonNull(factory.apply(key), resourceName + " factory returned null");
                entries.put(key, value);
                if (entries.size() > capacity) {
                    var eldest = entries.entrySet().iterator();
                    if (eldest.hasNext()) {
                        evicted = eldest.next().getValue();
                        eldest.remove();
                    }
                }
            }
        }
        if (evicted != null) {
            LOGGER.info("Evicting cached {} at capacity={}; in-flight operations on it fail retriably",
                    resourceName, capacity);
            closeQuietly(evicted);
        }
        return value;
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

    private void closeQuietly(V value) {
        try {
            value.close();
        } catch (Exception e) {
            // Never propagate a close failure: it must not mask the operation that triggered it.
            LOGGER.warn("Failed to close cached {}: {}", resourceName, e.getClass().getSimpleName());
        }
    }
}
