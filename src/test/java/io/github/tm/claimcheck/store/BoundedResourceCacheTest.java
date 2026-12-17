/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedResourceCacheTest {

    private static final String NAME = "resource";
    private static final int ROOMY = 4;
    private static final int ONE_ENTRY = 1;
    private static final int TWO_ENTRIES = 2;

    @Test
    void createsOnFirstUseAndReusesAfterwards() {
        var creations = new AtomicInteger();
        try (var cache = cacheOf(ROOMY)) {
            var first = cache.get("a", key -> newResource(key, creations));
            var second = cache.get("a", key -> newResource(key, creations));

            assertSame(first, second);
            assertEquals(1, creations.get());
            assertEquals(1, cache.size());
        }
    }

    @Test
    void keepsDistinctKeysApart() {
        try (var cache = cacheOf(ROOMY)) {
            var a = cache.get("a", Resource::new);
            var b = cache.get("b", Resource::new);

            assertEquals(2, cache.size());
            assertNotSame(a, b);
        }
    }

    @Test
    void evictsLeastRecentlyUsedAtCapacityAndClosesIt() {
        try (var cache = cacheOf(TWO_ENTRIES)) {
            var a = cache.get("a", Resource::new);
            var b = cache.get("b", Resource::new);
            markRecentlyUsed(cache, "a");
            var c = cache.get("c", Resource::new);

            assertEquals(2, cache.size());
            assertTrue(b.closed, "least recently used resource is closed on eviction");
            assertFalse(a.closed, "recently used resource is retained");
            assertFalse(c.closed);
        }
    }

    @Test
    void closeClosesEveryCachedResource() {
        var resources = new ArrayList<Resource>();
        var cache = cacheOf(ROOMY);
        for (var key : List.of("a", "b", "c")) {
            resources.add(cache.get(key, Resource::new));
        }

        cache.close();

        assertEquals(0, cache.size());
        assertTrue(resources.stream().allMatch(resource -> resource.closed));
    }

    @Test
    void closeIsIdempotent() {
        var cache = cacheOf(ROOMY);
        var resource = cache.get("a", Resource::new);

        cache.close();
        cache.close();

        assertEquals(1, resource.closeCount);
    }

    @Test
    void rejectsUseAfterClose() {
        var cache = cacheOf(ROOMY);
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.get("a", Resource::new));
    }

    @Test
    void rejectsFactoryThatReturnsNull() {
        try (var cache = cacheOf(ROOMY)) {
            assertThrows(NullPointerException.class, () -> cache.get("a", key -> null));
            assertEquals(0, cache.size());
        }
    }

    @Test
    void rejectsNullKey() {
        try (var cache = cacheOf(ROOMY)) {
            assertThrows(NullPointerException.class, () -> cache.get(null, Resource::new));
        }
    }

    @Test
    void rejectsNonPositiveCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new BoundedResourceCache<String, Resource>(NAME, 0, Runnable::run));
        assertThrows(IllegalArgumentException.class, () -> new BoundedResourceCache<String, Resource>(NAME, -1, Runnable::run));
    }

    @Test
    void closeFailureOfOneResourceDoesNotPreventClosingTheRest() {
        var cache = cacheOf(ROOMY);
        var failing = cache.get("a", Resource::failingOnClose);
        var healthy = cache.get("b", Resource::new);

        cache.close();

        assertTrue(failing.closeCount > 0);
        assertTrue(healthy.closed, "a failing close must not abort the remaining closes");
    }

    @Test
    void evictionFailureDoesNotPropagateToTheCaller() {
        try (var cache = cacheOf(ONE_ENTRY)) {
            cache.get("a", Resource::failingOnClose);

            var replacement = cache.get("b", Resource::new);

            assertFalse(replacement.closed);
            assertEquals(1, cache.size());
        }
    }

    @Test
    void evictionHandsTheCloseToTheCleanupExecutor() {
        var queued = new ArrayDeque<Runnable>();
        try (var cache = new BoundedResourceCache<String, Resource>(NAME, ONE_ENTRY, queued::add)) {
            var evicted = cache.get("a", Resource::new);

            cache.get("b", Resource::new);

            assertFalse(evicted.closed, "closing an AWS client blocks and must not run on the calling thread");
            assertEquals(1, queued.size());

            queued.poll().run();

            assertTrue(evicted.closed);
        }
    }

    @Test
    void evictionClosesOnTheCallingThreadWhenCleanupIsSaturated() {
        var rejecting = new Executor() {
            @Override
            public void execute(Runnable command) {
                throw new RejectedExecutionException("cleanup queue is full");
            }
        };
        try (var cache = new BoundedResourceCache<String, Resource>(NAME, ONE_ENTRY, rejecting)) {
            var evicted = cache.get("a", Resource::new);

            var replacement = cache.get("b", Resource::new);

            assertTrue(evicted.closed, "a rejected cleanup must still close the resource, not leak it");
            assertFalse(replacement.closed);
        }
    }

    @Test
    void closeDoesNotDependOnTheCleanupExecutor() {
        var queued = new ArrayDeque<Runnable>();
        var cache = new BoundedResourceCache<String, Resource>(NAME, ROOMY, queued::add);
        var resource = cache.get("a", Resource::new);

        cache.close();

        assertTrue(resource.closed, "shutdown closes on the calling thread so it is deterministic");
        assertTrue(queued.isEmpty());
    }

    private static BoundedResourceCache<String, Resource> cacheOf(int capacity) {
        return new BoundedResourceCache<>(NAME, capacity, Runnable::run);
    }

    private static void markRecentlyUsed(BoundedResourceCache<String, Resource> cache, String key) {
        cache.get(key, Resource::new);
    }

    private static Resource newResource(String key, AtomicInteger creations) {
        creations.incrementAndGet();
        return new Resource(key);
    }

    private static final class Resource implements AutoCloseable {

        private final String key;
        private boolean closed;
        private boolean failOnClose;
        private int closeCount;

        private Resource(String key) {
            this.key = key;
        }

        private static Resource failingOnClose(String key) {
            var resource = new Resource(key);
            resource.failOnClose = true;
            return resource;
        }

        @Override
        public void close() {
            closeCount++;
            closed = true;
            if (failOnClose) {
                throw new IllegalStateException("close failed for " + key);
            }
        }
    }
}
