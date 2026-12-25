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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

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
    private static final long TIMEOUT_SECONDS = 10;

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
    void asksBeforeEvictingOnlyWhenANewKeyWouldEvict() {
        var asked = new ArrayList<String>();
        try (var cache = cacheOf(ONE_ENTRY)) {
            cache.get("a", Resource::new, asked::add);
            cache.get("a", Resource::new, asked::add);
            cache.get("b", Resource::new, asked::add);

            assertEquals(List.of("b"), asked);
        }
    }

    @Test
    void keepsEveryEntryWhenTheQuestionBeforeEvictionFails() {
        try (var cache = cacheOf(ONE_ENTRY)) {
            var a = cache.get("a", Resource::new);

            assertThrows(IllegalStateException.class, () -> cache.get("b", Resource::new, key -> {
                throw new IllegalStateException("cannot be built");
            }));

            assertFalse(a.closed, "a refused key must not cost a cached resource");
            assertSame(a, cache.get("a", Resource::new));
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

    @Test
    void aSlowBuildDoesNotHoldUpLookupsOfOtherKeys() {
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        try (var cache = cacheOf(ROOMY)) {
            var warm = cache.get("warm", Resource::new);
            var slow = new Caller(cache, "slow", key -> blockedBuild(key, buildStarted, releaseBuild));
            awaitLatch(buildStarted);

            var warmLookup = new Caller(cache, "warm", Resource::new).finish();
            var otherBuild = new Caller(cache, "other", Resource::new).finish();

            assertSame(warm, warmLookup.resource());
            assertEquals("other", otherBuild.resource().key);
            assertTrue(slow.isStillRunning(), "the slow build was still in progress while the others were served");

            releaseBuild.countDown();
            assertEquals("slow", slow.finish().resource().key);
        }
    }

    @Test
    void callersForTheSameKeyShareOneBuild() {
        var builds = new AtomicInteger();
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        try (var cache = cacheOf(ROOMY)) {
            var builder = new Caller(cache, "a", key -> {
                builds.incrementAndGet();
                return blockedBuild(key, buildStarted, releaseBuild);
            });
            awaitLatch(buildStarted);
            var waiter = new Caller(cache, "a", key -> newResource(key, builds));
            waiter.awaitWaiting();

            releaseBuild.countDown();

            assertSame(builder.finish().resource(), waiter.finish().resource());
            assertEquals(1, builds.get(), "a caller that arrives during a build waits for it instead of repeating it");
        }
    }

    @Test
    void aFailedBuildIsSharedWithWaitersAndLeavesTheKeyFree() {
        var failure = new IllegalStateException("no credentials configured");
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        try (var cache = cacheOf(ROOMY)) {
            var builder = new Caller(cache, "a", key -> {
                buildStarted.countDown();
                awaitLatch(releaseBuild);
                throw failure;
            });
            awaitLatch(buildStarted);
            var waiter = new Caller(cache, "a", Resource::new);
            waiter.awaitWaiting();

            releaseBuild.countDown();

            assertSame(failure, builder.finish().failure());
            assertSame(failure, waiter.finish().failure());
            assertEquals(0, cache.size(), "a failed build must not leave a reservation behind");
            assertEquals("a", cache.get("a", Resource::new).key, "the next call builds again");
        }
    }

    @Test
    void aKeyStillBeingBuiltIsNotEvicted() {
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        try (var cache = cacheOf(TWO_ENTRIES)) {
            var settled = cache.get("settled", Resource::new);
            var slow = new Caller(cache, "slow", key -> blockedBuild(key, buildStarted, releaseBuild));
            awaitLatch(buildStarted);

            var other = cache.get("other", Resource::new);
            releaseBuild.countDown();
            var built = slow.finish().resource();

            assertFalse(built.closed, "evicting a build in flight would hand its caller a closed resource");
            assertFalse(other.closed);
            assertTrue(settled.closed, "the resource that was finished is the one evicted");
            assertEquals(TWO_ENTRIES, cache.size());
        }
    }

    @Test
    void aCacheFullOfBuildsInFlightRefusesANewKeyRatherThanGrowing() {
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        try (var cache = cacheOf(ONE_ENTRY)) {
            var slow = new Caller(cache, "slow", key -> blockedBuild(key, buildStarted, releaseBuild));
            awaitLatch(buildStarted);

            var refused = assertThrows(ObjectStoreException.class, () -> cache.get("other", Resource::new));

            assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, refused.reason(),
                    "a cache with no free slot is load, not a permanent failure");
            assertEquals(ONE_ENTRY, cache.size(), "a refused key must not leave a reservation behind");

            releaseBuild.countDown();
            assertFalse(slow.finish().resource().closed, "the build that held the slot still completes");
            assertEquals("other", cache.get("other", Resource::new).key, "a retry after the build succeeds");
        }
    }

    @Test
    void overlappingBuildsLeaveTheCacheAtCapacityOnceTheySettle() {
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        try (var cache = cacheOf(ONE_ENTRY)) {
            var slow = new Caller(cache, "slow", key -> blockedBuild(key, buildStarted, releaseBuild));
            awaitLatch(buildStarted);
            assertThrows(ObjectStoreException.class, () -> cache.get("other", Resource::new));

            releaseBuild.countDown();
            slow.finish();

            assertEquals(ONE_ENTRY, cache.size(), "a build in flight must not leave the cache over capacity");
            for (var key : List.of("other", "third", "fourth")) {
                cache.get(key, Resource::new);
                assertEquals(ONE_ENTRY, cache.size(), "every later insertion keeps the cache at its bound");
            }
        }
    }

    @Test
    void aResourceBuiltAfterTheCacheClosesIsClosedByItsBuilder() {
        var buildStarted = new CountDownLatch(1);
        var releaseBuild = new CountDownLatch(1);
        var cache = cacheOf(ROOMY);
        var builder = new Caller(cache, "a", key -> blockedBuild(key, buildStarted, releaseBuild));
        awaitLatch(buildStarted);

        cache.close();
        releaseBuild.countDown();

        var built = builder.finish().resource();
        assertTrue(built.closed, "a resource finished after shutdown has no owner left, so it must not leak");
        assertEquals(1, built.closeCount);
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

    private static Resource blockedBuild(String key, CountDownLatch started, CountDownLatch release) {
        started.countDown();
        awaitLatch(release);
        return new Resource(key);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "timed out waiting on the test's latch");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting on the test's latch", e);
        }
    }

    /**
     * Calls {@code cache.get} on a thread of its own and keeps the outcome, so a test can leave a
     * build in flight and observe what other callers do meanwhile. A caller that never returns
     * fails the test at {@link #finish()} rather than hanging it.
     */
    private static final class Caller {

        private final Thread thread;
        private volatile Resource resource;
        private volatile Throwable failure;

        private Caller(BoundedResourceCache<String, Resource> cache, String key, Function<String, Resource> factory) {
            this.thread = new Thread(() -> {
                try {
                    resource = cache.get(key, factory);
                } catch (RuntimeException | Error thrown) {
                    failure = thrown;
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        private void awaitWaiting() {
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            while (thread.getState() != Thread.State.WAITING) {
                assertTrue(System.nanoTime() < deadline, "the caller never started waiting");
                Thread.onSpinWait();
            }
        }

        private boolean isStillRunning() {
            return thread.isAlive();
        }

        private Caller finish() {
            try {
                thread.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while waiting for the caller", e);
            }
            assertFalse(thread.isAlive(), "the caller did not return");
            return this;
        }

        private Resource resource() {
            return resource;
        }

        private Throwable failure() {
            return failure;
        }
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
