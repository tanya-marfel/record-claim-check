/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedResourceCacheTest {

    private static final Duration PATIENCE = Duration.ofSeconds(5);

    /**
     * A build held open blocks the thread that runs it, so callers get threads of their own rather
     * than the common pool, whose parallelism can be one on a small machine.
     */
    private final ExecutorService callers = Executors.newCachedThreadPool();

    @AfterEach
    void stopCallers() {
        callers.shutdownNow();
    }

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

    @Test
    void aPeekIsAnsweredWhileAnotherKeyIsStillBeingBuilt() throws Exception {
        var building = new CountDownLatch(1);
        var finishBuilding = new CountDownLatch(1);
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            var cached = cache.get("a", Resource::new);
            var slowBuild = run(() -> cache.get("b", heldBuild(building, finishBuilding)));
            awaitStart(building);

            var peeked = run(() -> cache.peek("a"));

            assertSame(cached, peeked.get(PATIENCE.toSeconds(), TimeUnit.SECONDS),
                    "a lookup of a cached resource must not wait for an unrelated build");
            assertEquals(1, finishBuilding.getCount(), "the build was still in progress");
            finishBuilding.countDown();
            assertNotNull(slowBuild.get(PATIENCE.toSeconds(), TimeUnit.SECONDS));
        }
    }

    @Test
    void aBuildOfOneKeyDoesNotHoldUpABuildOfAnother() throws Exception {
        var building = new CountDownLatch(1);
        var finishBuilding = new CountDownLatch(1);
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            var slowBuild = run(() -> cache.get("a", heldBuild(building, finishBuilding)));
            awaitStart(building);

            var otherBuild = run(() -> cache.get("b", Resource::new));

            assertNotNull(otherBuild.get(PATIENCE.toSeconds(), TimeUnit.SECONDS),
                    "creation is per key, so one cold key does not serialize the rest");
            finishBuilding.countDown();
            assertNotNull(slowBuild.get(PATIENCE.toSeconds(), TimeUnit.SECONDS));
        }
    }

    @Test
    void callersWantingTheSameKeyShareOneBuild() throws Exception {
        var creations = new AtomicInteger();
        var building = new CountDownLatch(1);
        var finishBuilding = new CountDownLatch(1);
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            Function<String, Resource> held = key -> {
                creations.incrementAndGet();
                return heldBuild(building, finishBuilding).apply(key);
            };
            var first = run(() -> cache.get("a", held));
            awaitStart(building);
            var second = run(() -> cache.get("a", held));

            assertThrows(TimeoutException.class, () -> second.get(200, TimeUnit.MILLISECONDS),
                    "a second caller waits for the build in progress rather than starting another");
            finishBuilding.countDown();

            assertSame(first.get(PATIENCE.toSeconds(), TimeUnit.SECONDS),
                    second.get(PATIENCE.toSeconds(), TimeUnit.SECONDS));
            assertEquals(1, creations.get());
            assertEquals(1, cache.size());
        }
    }

    @Test
    void aFailedBuildIsReportedToTheWaitingCallerAndCachesNothing() throws Exception {
        var building = new CountDownLatch(1);
        var finishBuilding = new CountDownLatch(1);
        try (var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run)) {
            var failing = run(() -> cache.get("a", key -> {
                building.countDown();
                await(finishBuilding);
                throw new IllegalStateException("build failed for " + key);
            }));
            awaitStart(building);
            var waiting = run(() -> cache.get("a", Resource::new));
            assertThrows(TimeoutException.class, () -> waiting.get(200, TimeUnit.MILLISECONDS));

            finishBuilding.countDown();

            assertInstanceOf(IllegalStateException.class, failureOf(failing));
            assertInstanceOf(IllegalStateException.class, failureOf(waiting),
                    "a waiting caller is told the build failed rather than waiting on");
            assertEquals(0, cache.size(), "a failed build caches nothing");
            assertNotNull(cache.get("a", Resource::new), "the next request builds again");
        }
    }

    @Test
    void aResourceFinishedAfterCloseIsClosedRatherThanLeaked() throws Exception {
        var building = new CountDownLatch(1);
        var finishBuilding = new CountDownLatch(1);
        var built = new AtomicReference<Resource>();
        var cache = new BoundedResourceCache<String, Resource>("resource", 4, Runnable::run);
        var slowBuild = run(() -> cache.get("a", key -> {
            var resource = heldBuild(building, finishBuilding).apply(key);
            built.set(resource);
            return resource;
        }));
        awaitStart(building);

        cache.close();
        finishBuilding.countDown();

        assertInstanceOf(IllegalStateException.class, failureOf(slowBuild));
        assertTrue(built.get().closed, "nothing else holds a resource the closed cache never took");
        assertEquals(0, cache.size());
    }

    private <T> CompletableFuture<T> run(java.util.function.Supplier<T> caller) {
        return CompletableFuture.supplyAsync(caller, callers);
    }

    /**
     * A factory that reports it has started and then stays inside itself until released, so a test
     * can observe what other callers do while a build is in progress.
     */
    private static Function<String, Resource> heldBuild(CountDownLatch started, CountDownLatch release) {
        return key -> {
            started.countDown();
            await(release);
            return new Resource(key);
        };
    }

    private static void awaitStart(CountDownLatch started) throws InterruptedException {
        assertTrue(started.await(PATIENCE.toSeconds(), TimeUnit.SECONDS), "the held build never started");
    }

    private static void await(CountDownLatch release) {
        try {
            if (!release.await(PATIENCE.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException("the held build was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Throwable failureOf(CompletableFuture<?> caller) {
        return assertThrows(ExecutionException.class,
                () -> caller.get(PATIENCE.toSeconds(), TimeUnit.SECONDS)).getCause();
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
