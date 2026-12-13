/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedResourceCacheTest {

    @Test
    void createsOnFirstUseAndReusesAfterwards() {
        var creations = new AtomicInteger();
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4)) {
            var first = cache.get("a", key -> newResource(key, creations));
            var second = cache.get("a", key -> newResource(key, creations));

            assertSame(first, second);
            assertEquals(1, creations.get());
            assertEquals(1, cache.size());
        }
    }

    @Test
    void keepsDistinctKeysApart() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4)) {
            var a = cache.get("a", Resource::new);
            var b = cache.get("b", Resource::new);

            assertEquals(2, cache.size());
            assertFalse(a == b);
        }
    }

    @Test
    void evictsLeastRecentlyUsedAtCapacityAndClosesIt() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 2)) {
            var a = cache.get("a", Resource::new);
            var b = cache.get("b", Resource::new);
            cache.get("a", Resource::new);     // makes "b" the least recently used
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
        var cache = new BoundedResourceCache<String, Resource>("resource", 4);
        for (var key : List.of("a", "b", "c")) {
            resources.add(cache.get(key, Resource::new));
        }

        cache.close();

        assertEquals(0, cache.size());
        assertTrue(resources.stream().allMatch(resource -> resource.closed));
    }

    @Test
    void closeIsIdempotent() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4);
        var resource = cache.get("a", Resource::new);

        cache.close();
        cache.close();

        assertEquals(1, resource.closeCount);
    }

    @Test
    void rejectsUseAfterClose() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4);
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.get("a", Resource::new));
    }

    @Test
    void rejectsFactoryThatReturnsNull() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4)) {
            assertThrows(NullPointerException.class, () -> cache.get("a", key -> null));
            assertEquals(0, cache.size());
        }
    }

    @Test
    void rejectsNullKey() {
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4)) {
            assertThrows(NullPointerException.class, () -> cache.get(null, Resource::new));
        }
    }

    @Test
    void rejectsNonPositiveCapacity() {
        assertThrows(IllegalArgumentException.class, () -> new BoundedResourceCache<String, Resource>("resource", 0));
        assertThrows(IllegalArgumentException.class, () -> new BoundedResourceCache<String, Resource>("resource", -1));
    }

    @Test
    void closeFailureOfOneResourceDoesNotPreventClosingTheRest() {
        var cache = new BoundedResourceCache<String, Resource>("resource", 4);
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
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 1)) {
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
