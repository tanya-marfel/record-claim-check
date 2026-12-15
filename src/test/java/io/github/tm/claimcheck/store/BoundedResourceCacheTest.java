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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedResourceCacheTest {

    @Test
    void createsOnFirstUseAndReusesAfterwards() {
        var creations = new AtomicInteger();
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            var first = cache.get("a", key -> newResource(key, creations));
            var second = cache.get("a", key -> newResource(key, creations));

            assertSame(first, second);
            assertEquals(1, creations.get());
            assertEquals(1, cache.size());
        }
    }

    @Test
    void keepsDistinctKeysApart() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            var a = cache.get("a", Resource::new);
            var b = cache.get("b", Resource::new);

            assertEquals(2, cache.size());
            assertFalse(a == b);
        }
    }

    @Test
    void evictsLeastRecentlyUsedAtCapacityAndClosesIt() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 2, Runnable::run)) {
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
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run);
        for (var key : List.of("a", "b", "c")) {
            resources.add(cache.get(key, Resource::new));
        }

        cache.close();

        assertEquals(0, cache.size());
        assertTrue(resources.stream().allMatch(resource -> resource.closed));
    }

    @Test
    void closeIsIdempotent() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run);
        var resource = cache.get("a", Resource::new);

        cache.close();
        cache.close();

        assertEquals(1, resource.closeCount);
    }

    @Test
    void rejectsUseAfterClose() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run);
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.get("a", Resource::new));
    }

    @Test
    void rejectsFactoryThatReturnsNull() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            assertThrows(NullPointerException.class, () -> cache.get("a", key -> null));
            assertEquals(0, cache.size());
        }
    }

    @Test
    void rejectsNullKey() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            assertThrows(NullPointerException.class, () -> cache.get(null, Resource::new));
        }
    }

    @Test
    void rejectsNonPositiveCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new BoundedResourceCache<String, Resource>("resource", 0, Runnable::run));
        assertThrows(IllegalArgumentException.class, () -> new BoundedResourceCache<String, Resource>("resource", -1, Runnable::run));
    }

    @Test
    void closeFailureOfOneResourceDoesNotPreventClosingTheRest() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run);
        var failing = cache.get("a", key -> {
            var resource = new Resource(key);
            resource.failOnClose = true;
            return resource;
        });
        var healthy = cache.get("b", Resource::new);

        cache.close();

        assertTrue(failing.closeCount > 0);
        assertTrue(healthy.closed, "a failing close must not abort the remaining closes");
    }

    @Test
    void evictionFailureDoesNotPropagateToTheCaller() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 1, Runnable::run)) {
            cache.get("a", key -> {
                var resource = new Resource(key);
                resource.failOnClose = true;
                return resource;
            });

            var replacement = cache.get("b", Resource::new);

            assertFalse(replacement.closed);
            assertEquals(1, cache.size());
        }
    }

    @Test
    void evictionHandsTheCloseToTheCleanupExecutor() {
        var queued = new ArrayDeque<Runnable>();
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 1, queued::add)) {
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
        var rejecting = new java.util.concurrent.Executor() {
            @Override
            public void execute(Runnable command) {
                throw new RejectedExecutionException("cleanup queue is full");
            }
        };
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 1, rejecting)) {
            var evicted = cache.get("a", Resource::new);

            var replacement = cache.get("b", Resource::new);

            assertTrue(evicted.closed, "a rejected cleanup must still close the resource, not leak it");
            assertFalse(replacement.closed);
        }
    }

    @Test
    void closeDoesNotDependOnTheCleanupExecutor() {
        var queued = new ArrayDeque<Runnable>();
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, queued::add);
        var resource = cache.get("a", Resource::new);

        cache.close();

        assertTrue(resource.closed, "shutdown closes on the calling thread so it is deterministic");
        assertTrue(queued.isEmpty());
    }

    @Test
    void peekReturnsNothingRatherThanCreating() {
        var creations = new AtomicInteger();
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            assertNull(cache.peek("a"),
                    "a caller that may not pay for creation must be able to ask without starting it");
            assertEquals(0, creations.get());

            cache.get("a", key -> newResource(key, creations));

            assertNotNull(cache.peek("a"));
            assertEquals(1, creations.get(), "peeking after creation does not create a second one");
        }
    }

    @Test
    void peekCountsAsUseSoAPeekedResourceIsNotTheNextEvicted() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 2, Runnable::run)) {
            var first = cache.get("a", Resource::new);
            cache.get("b", Resource::new);

            cache.peek("a");
            cache.get("c", Resource::new);

            assertFalse(first.closed, "the peeked resource was the most recently used, so it stays");
            assertNotNull(cache.peek("a"));
            assertNull(cache.peek("b"), "the least recently used entry was evicted instead");
        }
    }

    @Test
    void peekOnAClosedCacheFails() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run);
        cache.get("a", Resource::new);

        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.peek("a"));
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
