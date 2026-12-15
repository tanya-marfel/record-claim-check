/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.ArrayList;
import java.util.HashMap;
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
 * <p>The monitor is held for hash lookups only, never across creation. Building a resource here
 * starts an HTTP client or a refresh thread and reads configuration from disk, and holding the
 * monitor across that would make every lookup wait for it, including a {@link #peek(Object)} of an
 * unrelated key from a proxy event loop (ADR 0007). One caller therefore claims a key and builds
 * it outside the monitor; callers that want the same key while it is being built wait on that
 * creation rather than starting a second one, so a resource is still built once however many
 * callers ask at once.
 *
 * <p>Waiting for another caller's creation is still waiting, so a caller that must not block does
 * not call {@link #get(Object, Function)} at all: it asks {@link #peek(Object)} first and hands
 * creation to an executor when that misses.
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

    private final String resourceName;
    private final int capacity;
    private final Executor closer;
    private final Map<K, V> entries;
    private final Map<K, CompletableFuture<V>> creations;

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
        this.entries = new LinkedHashMap<>(16, 0.75f, true);
        this.creations = new HashMap<>();
    }

    /**
     * Returns the resource cached under {@code key}, creating it with {@code factory} on first use.
     *
     * <p>Creation runs on the calling thread, outside the monitor, and may take as long as the
     * factory does. The caller must be one that can wait.
     *
     * @throws IllegalStateException if the cache has been closed, or is closed while {@code
     *         factory} is still building
     */
    V get(K key, Function<K, V> factory) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(factory, "factory");
        CompletableFuture<V> claimed = null;
        CompletableFuture<V> alreadyRunning;
        synchronized (this) {
            requireOpen();
            var cached = entries.get(key);
            if (cached != null) {
                return cached;
            }
            alreadyRunning = creations.get(key);
            if (alreadyRunning == null) {
                claimed = new CompletableFuture<>();
                creations.put(key, claimed);
            }
        }
        return claimed != null ? create(key, factory, claimed) : awaitCreation(alreadyRunning);
    }

    /**
     * Returns the resource cached under {@code key}, or {@code null} when there is none.
     *
     * <p>Nothing is created, and nothing in progress is waited for: a key that another caller is
     * still building reads as absent. This is the lookup a caller makes when it may not pay for
     * creation itself, a proxy event loop for example, so that it can hand the work to an executor
     * and only then call {@link #get(Object, Function)}. The entry counts as used, so a resource
     * found here is not the next one evicted.
     *
     * @throws IllegalStateException if the cache has been closed
     */
    synchronized V peek(K key) {
        Objects.requireNonNull(key, "key");
        requireOpen();
        return entries.get(key);
    }

    /**
     * Returns the number of cached resources, not counting any still being built.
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
     * Builds the resource for {@code key} and hands it to every caller waiting on {@code creation},
     * including the failure when the factory throws, so that a failed build is reported to all of
     * them rather than leaving them waiting. Nothing is cached in that case, so the next request
     * tries again instead of inheriting the failure.
     */
    private V create(K key, Function<K, V> factory, CompletableFuture<V> creation) {
        try {
            var created = Objects.requireNonNull(
                    factory.apply(key), resourceName + " factory returned null");
            retain(key, created);
            creation.complete(created);
            return created;
        } catch (RuntimeException | Error e) {
            creation.completeExceptionally(e);
            throw e;
        } finally {
            forgetCreation(key, creation);
        }
    }

    /**
     * Waits for the caller that claimed {@code key} to finish, and reports what it got. The wait
     * is off the monitor, so it holds up neither a lookup of another key nor a {@link #peek}.
     */
    private V awaitCreation(CompletableFuture<V> creation) {
        try {
            return creation.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw e;
        }
    }

    /**
     * Publishes a freshly built resource, evicting the least recently used entry when that takes
     * the cache past its capacity.
     *
     * <p>A cache closed while the resource was being built does not store it: {@link #close()} has
     * already closed everything it knew about, so nothing else would ever close this one.
     */
    private void retain(K key, V created) {
        V evicted = null;
        boolean closedWhileBuilding;
        synchronized (this) {
            closedWhileBuilding = closed;
            if (!closedWhileBuilding) {
                entries.put(key, created);
                if (entries.size() > capacity) {
                    var eldest = entries.entrySet().iterator();
                    if (eldest.hasNext()) {
                        evicted = eldest.next().getValue();
                        eldest.remove();
                    }
                }
            }
        }
        if (closedWhileBuilding) {
            closeQuietly(created);
            throw new IllegalStateException(resourceName + " cache is closed");
        }
        if (evicted != null) {
            LOGGER.info("Evicting cached {} at capacity={}; in-flight operations on it fail retriably",
                    resourceName, capacity);
            closeAsync(evicted);
        }
    }

    private synchronized void forgetCreation(K key, CompletableFuture<V> creation) {
        creations.remove(key, creation);
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException(resourceName + " cache is closed");
        }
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
