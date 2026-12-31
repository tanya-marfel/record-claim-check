/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AsyncCredentialsProviderTest {

    private static final long WAIT_SECONDS = 5;

    private static final AwsBasicCredentials CREDENTIALS =
            AwsBasicCredentials.create("test-access-key", "test-secret-key");

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CredentialLookupMetrics metrics = new CredentialLookupMetrics(registry);

    @Test
    void resolvesOnTheExecutorRatherThanTheCallingThread() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        try {
            var resolvingThread = new AtomicReference<Thread>();
            var provider = new AsyncCredentialsProvider(
                    () -> {
                        resolvingThread.set(Thread.currentThread());
                        return CREDENTIALS;
                    },
                    executor, metrics);

            var identity = provider.resolveIdentity(ResolveIdentityRequest.builder().build()).join();

            assertEquals(CREDENTIALS, identity);
            assertNotSame(Thread.currentThread(), resolvingThread.get(),
                    "a blocking STS call must never run on the thread that asked for credentials");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shedsTheRequestRetriablyWhenTheResolverQueueIsFull() {
        Executor saturated = command -> {
            throw new RejectedExecutionException("resolver queue is full");
        };
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, saturated, metrics);

        var failure = assertThrows(CompletionException.class,
                () -> provider.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

        var storeException = assertInstanceOf(ObjectStoreException.class, failure.getCause());
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, storeException.reason(),
                "a full queue is load, so the produce or fetch must stay retriable");
    }

    @Test
    void shedsTheRequestWithoutThrowingAtTheCallSite() {
        Executor saturated = command -> {
            throw new RejectedExecutionException("resolver queue is full");
        };
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, saturated, metrics);

        var stage = provider.resolveIdentity(ResolveIdentityRequest.builder().build());

        assertTrue(stage.isCompletedExceptionally(),
                "the SDK resolves identities from an event loop, so the failure belongs on the stage");
    }

    @Test
    void reportsTheAwsCredentialsIdentityType() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, Runnable::run, metrics);

        assertEquals(AwsCredentialsIdentity.class, provider.identityType());
    }

    @Test
    void closeReleasesACloseableDelegateOnlyOnce() {
        var delegate = new CloseableProvider();
        var provider = new AsyncCredentialsProvider(delegate, Runnable::run, metrics);

        assertFalse(delegate.closed);
        provider.close();

        assertTrue(delegate.closed);
    }

    @Test
    void closeToleratesADelegateThatIsNotCloseable() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, Runnable::run, metrics);

        provider.close();
    }

    @Test
    void aResolutionStillQueuedWhenTheProviderClosesIsFailedRatherThanLeftPending() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var occupied = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try {
            executor.execute(() -> {
                occupied.countDown();
                awaitQuietly(release);
            });
            assertTrue(occupied.await(WAIT_SECONDS, TimeUnit.SECONDS), "the resolver thread was never occupied");
            var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, executor, metrics);
            var queued = provider.resolveIdentity(ResolveIdentityRequest.builder().build());
            assertFalse(queued.isDone(), "the resolution is queued behind the occupied thread");

            provider.close();
            executor.shutdownNow();

            var failure = assertThrows(ExecutionException.class, () -> queued.get(WAIT_SECONDS, TimeUnit.SECONDS),
                    "shutdownNow discards a queued task, so an untracked resolution would never complete")
                    .getCause();
            var storeException = assertInstanceOf(ObjectStoreException.class, failure);
            assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, storeException.reason(),
                    "a request abandoned at shutdown must stay retriable rather than hang");
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void aResolutionAskedForAfterCloseNeverReachesTheDelegate() {
        var executor = Executors.newSingleThreadExecutor();
        try {
            var resolves = new AtomicInteger();
            var provider = new AsyncCredentialsProvider(
                    () -> {
                        resolves.incrementAndGet();
                        return CREDENTIALS;
                    },
                    executor, metrics);
            provider.close();

            var refused = provider.resolveIdentity(ResolveIdentityRequest.builder().build());

            var failure = assertThrows(CompletionException.class, refused::join).getCause();
            assertInstanceOf(ObjectStoreException.class, failure);
            assertEquals(0, resolves.get(), "a closed provider must not call STS");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void callsMadeWhileALookupIsUnderWayShareIt() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, lookups::add, metrics);

        var calls = askForCredentials(provider, 8);

        assertEquals(1, lookups.size(), "calls for one role must not occupy the threads other topics need");
        runNext(lookups);
        calls.forEach(call -> assertEquals(CREDENTIALS, call.getNow(null)));
    }

    @Test
    void aCallMadeAfterALookupFailedStartsANewOne() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(failingOnce(), lookups::add, metrics);
        var failed = askForCredentials(provider);
        runNext(lookups);
        assertTrue(failed.isCompletedExceptionally(), "the first lookup fails");

        var retried = askForCredentials(provider);
        runNext(lookups);

        assertEquals(CREDENTIALS, retried.getNow(null));
    }

    @Test
    void aCallerThatGivesUpDoesNotFailTheOthersSharingItsLookup() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, lookups::add, metrics);
        var impatient = askForCredentials(provider);
        var patient = askForCredentials(provider);

        impatient.cancel(true);
        runNext(lookups);

        assertEquals(CREDENTIALS, patient.getNow(null));
    }

    @Test
    void closingFailsEveryCallSharingALookup() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, lookups::add, metrics);
        var calls = askForCredentials(provider, 3);

        provider.close();

        calls.forEach(call -> assertTrue(call.isCompletedExceptionally(), "no call may be left waiting"));
    }

    @Test
    void aClosedProviderDoesNotCallTheDelegateWhenTheQueuedLookupRuns() {
        var lookups = new ArrayDeque<Runnable>();
        var resolves = new AtomicInteger();
        var provider = new AsyncCredentialsProvider(
                () -> {
                    resolves.incrementAndGet();
                    return CREDENTIALS;
                },
                lookups::add, metrics);
        var call = askForCredentials(provider);

        provider.close();
        runNext(lookups);

        assertTrue(call.isCompletedExceptionally(), "closing must fail the pending call");
        assertEquals(0, resolves.get(), "a closed provider must not invoke its delegate when the queue drains");
    }

    @Test
    void rejectsExcessCallersWhenTooManyShareALookup() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, lookups::add, 2, metrics);

        var admitted = askForCredentials(provider, 2);
        var rejected = askForCredentials(provider);

        var failure = assertThrows(CompletionException.class, rejected::join).getCause();
        var storeException = assertInstanceOf(ObjectStoreException.class, failure);
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, storeException.reason(),
                "excess waiters must be shed retriably rather than accumulating without bound");
        runNext(lookups);
        admitted.forEach(call -> assertEquals(CREDENTIALS, call.getNow(null)));
    }

    @Test
    void aCancelledCallerReleasesItsSlotForAnotherWaiter() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, lookups::add, 2, metrics);
        var first = askForCredentials(provider);
        var second = askForCredentials(provider);

        first.cancel(true);
        var third = askForCredentials(provider);

        assertFalse(third.isCompletedExceptionally(), "a cancelled waiter must free its admission slot");
        runNext(lookups);
        assertEquals(CREDENTIALS, second.getNow(null));
        assertEquals(CREDENTIALS, third.getNow(null));
    }

    @Test
    void closingWhileDeliveringCredentialsFailsRemainingWaiters() {
        var lookups = new ArrayDeque<Runnable>();
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, lookups::add, metrics);
        var first = askForCredentials(provider);
        var second = askForCredentials(provider);
        first.thenRun(provider::close);
        second.thenRun(provider::close);

        runNext(lookups);

        long succeeded = List.of(first, second).stream()
                .filter(call -> !call.isCompletedExceptionally())
                .count();
        long failed = List.of(first, second).stream()
                .filter(CompletableFuture::isCompletedExceptionally)
                .count();
        assertEquals(1, succeeded, "only the waiter that completed before close may receive credentials");
        assertEquals(1, failed, "remaining waiters must fail once the provider closes");
    }

    @Test
    void showsBothRejectionCountsBeforeAnyLookupIsRejected() {
        assertRejectionsCounted(0, 0);
    }

    @Test
    void countsEachCallerRejectedAtTheWaiterLimit() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, new ArrayDeque<Runnable>()::add, 2, metrics);

        askForCredentials(provider, 4);

        assertRejectionsCounted(2, 0);
    }

    @Test
    void countsALookupRejectedByAFullQueue() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, saturatedExecutor(), metrics);

        askForCredentials(provider);

        assertRejectionsCounted(0, 1);
    }

    @Test
    void doesNotCountALookupRefusedByAClosedProviderAsRejected() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, Runnable::run, metrics);
        provider.close();

        askForCredentials(provider);

        assertRejectionsCounted(0, 0);
    }

    @Test
    void doesNotCountASubmissionRefusedWhileTheProviderClosesAsAFullQueue() {
        var provider = providerClosedWhileItSubmitsItsLookup();

        askForCredentials(provider);

        assertRejectionsCounted(0, 0);
    }

    private AsyncCredentialsProvider providerClosedWhileItSubmitsItsLookup() {
        var provider = new AtomicReference<AsyncCredentialsProvider>();
        Executor shutDownByTheClose = command -> {
            provider.get().close();
            throw new RejectedExecutionException("resolver is shut down");
        };
        provider.set(new AsyncCredentialsProvider(() -> CREDENTIALS, shutDownByTheClose, metrics));
        return provider.get();
    }

    private void assertRejectionsCounted(int atWaiterLimit, int byFullQueue) {
        assertEquals(atWaiterLimit, rejections("waiter_limit"));
        assertEquals(byFullQueue, rejections("queue_full"));
    }

    private double rejections(String cause) {
        return registry.get("claim_check_credential_lookups_rejected").tag("cause", cause).counter().count();
    }

    private static Executor saturatedExecutor() {
        return command -> {
            throw new RejectedExecutionException("resolver queue is full");
        };
    }

    private static CompletableFuture<? extends AwsCredentialsIdentity> askForCredentials(
            AsyncCredentialsProvider provider) {
        return provider.resolveIdentity(ResolveIdentityRequest.builder().build());
    }

    private static List<? extends CompletableFuture<? extends AwsCredentialsIdentity>> askForCredentials(
            AsyncCredentialsProvider provider, int times) {
        return IntStream.range(0, times).mapToObj(call -> askForCredentials(provider)).toList();
    }

    private static void runNext(Queue<Runnable> lookups) {
        lookups.remove().run();
    }

    private static AwsCredentialsProvider failingOnce() {
        var attempts = new AtomicInteger();
        return () -> {
            if (attempts.getAndIncrement() == 0) {
                throw new IllegalStateException("STS is unavailable");
            }
            return CREDENTIALS;
        };
    }

    private static void awaitQuietly(CountDownLatch release) {
        try {
            release.await(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class CloseableProvider implements AwsCredentialsProvider, SdkAutoCloseable {

        private boolean closed;

        @Override
        public AwsBasicCredentials resolveCredentials() {
            return CREDENTIALS;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
