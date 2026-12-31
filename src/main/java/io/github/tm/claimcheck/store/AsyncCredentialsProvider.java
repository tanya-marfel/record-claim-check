/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

/**
 * Resolves credentials from a delegate {@link AwsCredentialsProvider} on {@code executor} rather
 * than on the caller's thread (ADR 0007).
 *
 * <p>{@code StsAssumeRoleCredentialsProvider} caches credentials and refreshes them in the
 * background, so a resolve is normally an in-memory read. The first resolve for a role, and any
 * refresh that the background prefetch did not complete in time, do call STS and block the thread
 * that resolves them. Filter methods run on Netty event loops, so that work is moved onto a
 * dedicated executor and reaches the caller as a {@link CompletableFuture}.
 *
 * <p>The SDK's own provider is used rather than a hand-written assume-role cache so that refresh,
 * prefetch, and expiry handling stay with the maintained implementation.
 *
 * <p>{@code executor} has a bounded queue. When it is full, the request is shed as a retriable
 * failure instead of being queued: a backlog of credential work would hold heap and would, in any
 * case, outlive the API call timeout of the requests waiting on it (ADR 0004).
 *
 * <p>Calls made while a resolution is under way share it. The threads and the queue serve every
 * role and topic, and one produce or fetch makes several store calls at once, so a resolution per
 * call would let a single message waiting for STS hold up topics whose credentials are cached.
 * Each caller gets its own copy, so one that gives up does not fail the others.
 *
 * <p>The resolution under way is tracked until it completes, so that {@link #close()} can fail it.
 * The executor behind this provider is shut down with {@code shutdownNow}, which discards whatever
 * is still queued without running it; an untracked resolution would then never complete, and the
 * produce or fetch waiting on it would hang rather than fail (ADR 0004). Eviction closes a provider
 * the same way, so a request caught by it fails retriably alongside the S3 client that was evicted
 * with it.
 */
final class AsyncCredentialsProvider implements IdentityProvider<AwsCredentialsIdentity>, AutoCloseable {

    static final int DEFAULT_MAX_WAITERS = 256;

    private final AwsCredentialsProvider delegate;
    private final Executor executor;
    private final int maxWaiters;
    private final CredentialLookupMetrics metrics;
    private final AtomicReference<PendingResolution> underWay = new AtomicReference<>();
    private final Set<PendingResolution> outstanding = ConcurrentHashMap.newKeySet();

    private volatile boolean closed;

    AsyncCredentialsProvider(
            AwsCredentialsProvider delegate, Executor executor, CredentialLookupMetrics metrics) {
        this(delegate, executor, DEFAULT_MAX_WAITERS, metrics);
    }

    AsyncCredentialsProvider(
            AwsCredentialsProvider delegate, Executor executor, int maxWaiters, CredentialLookupMetrics metrics) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.executor = Objects.requireNonNull(executor, "executor");
        if (maxWaiters < 1) {
            throw new IllegalArgumentException("maxWaiters must be at least 1");
        }
        this.maxWaiters = maxWaiters;
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    @Override
    public Class<AwsCredentialsIdentity> identityType() {
        return AwsCredentialsIdentity.class;
    }

    @Override
    public CompletableFuture<? extends AwsCredentialsIdentity> resolveIdentity(ResolveIdentityRequest request) {
        while (true) {
            if (closed) {
                return providerClosed();
            }
            var pending = new PendingResolution(maxWaiters);
            var caller = pending.addInitialWaiter();
            var shared = underWay.compareAndExchange(null, pending);
            if (shared != null) {
                var waiter = shared.tryAddWaiter();
                if (waiter != null) {
                    return waiter;
                }
                continue;
            }
            outstanding.add(pending);
            if (closed) {
                abandon(pending);
                return caller;
            }
            start(pending);
            return caller;
        }
    }

    /**
     * Abandons {@code pending} when this provider has closed in the meantime, so that a close
     * racing a resolution cannot leave one outstanding.
     */
    private void start(PendingResolution pending) {
        try {
            executor.execute(() -> runLookup(pending));
        } catch (RejectedExecutionException e) {
            countFullQueueUnlessClosing();
            settle(pending, null, resolverQueueFull());
        }
        if (closed) {
            abandon(pending);
        }
    }

    private void countFullQueueUnlessClosing() {
        if (!closed) {
            metrics.rejectedByFullQueue();
        }
    }

    private void runLookup(PendingResolution pending) {
        if (closed || pending.isDone()) {
            abandon(pending);
            return;
        }
        try {
            settle(pending, delegate.resolveCredentials(), null);
        } catch (Throwable error) {
            settle(pending, null, error);
        }
    }

    /**
     * Stops sharing {@code pending} before completing it, so that a caller retrying as soon as it
     * fails starts a new one, while keeping it tracked in {@link #outstanding} until completion so
     * a concurrent close cannot miss it.
     */
    private void settle(
            PendingResolution pending, AwsCredentialsIdentity identity, Throwable error) {
        underWay.compareAndSet(pending, null);
        if (error != null) {
            pending.complete(null, error);
        } else if (closed) {
            pending.complete(null, abandonedFailure());
        } else {
            pending.complete(identity, null);
        }
        outstanding.remove(pending);
    }

    /**
     * Fails a resolution that will never be answered. The reason is retriable: the provider is
     * going away, which is shutdown or eviction, not a verdict on the request.
     */
    private void abandon(PendingResolution pending) {
        settle(pending, null, abandonedFailure());
    }

    private static void abandonOnClose(PendingResolution pending) {
        pending.abandon(abandonedFailure());
    }

    private static ObjectStoreException abandonedFailure() {
        return retriableFailure("abandoned: the provider is closed");
    }

    private static CompletableFuture<AwsCredentialsIdentity> providerClosed() {
        return CompletableFuture.failedFuture(retriableFailure("refused: the provider is closed"));
    }

    private static CompletableFuture<AwsCredentialsIdentity> tooManyWaiters() {
        return CompletableFuture.failedFuture(retriableFailure("rejected: too many callers waiting for credentials"));
    }

    /**
     * Reports a shed request on the returned stage rather than by throwing: the caller is an SDK
     * identity resolution that may run on an event loop, and a failed stage keeps the failure on
     * the request's own path.
     */
    private static ObjectStoreException resolverQueueFull() {
        return retriableFailure("rejected: resolver queue is full");
    }

    private static ObjectStoreException retriableFailure(String outcome) {
        return new ObjectStoreException(Reason.THROTTLED_OR_UNAVAILABLE, "credential resolution " + outcome);
    }

    /**
     * Stops answering, fails whatever was still outstanding, and only then releases the delegate,
     * so that no resolution is left waiting on a provider that has gone.
     */
    @Override
    public void close() {
        closed = true;
        outstanding.forEach(AsyncCredentialsProvider::abandonOnClose);
        outstanding.clear();
        if (delegate instanceof SdkAutoCloseable closeable) {
            closeable.close();
        }
    }

    private final class PendingResolution {

        private final Set<CompletableFuture<AwsCredentialsIdentity>> waiters = ConcurrentHashMap.newKeySet();
        private final AtomicInteger activeWaiters = new AtomicInteger();
        private final AtomicReference<Outcome> outcome = new AtomicReference<>();
        private final int maxWaiters;

        private PendingResolution(int maxWaiters) {
            this.maxWaiters = maxWaiters;
        }

        private CompletableFuture<AwsCredentialsIdentity> addInitialWaiter() {
            activeWaiters.incrementAndGet();
            var waiter = new CompletableFuture<AwsCredentialsIdentity>();
            waiters.add(waiter);
            waiter.whenComplete((identity, error) -> removeWaiter(waiter));
            return waiter;
        }

        private CompletableFuture<AwsCredentialsIdentity> tryAddWaiter() {
            if (outcome.get() != null) {
                return null;
            }
            int previous = activeWaiters.getAndUpdate(count -> count < maxWaiters ? count + 1 : count);
            if (previous >= maxWaiters) {
                metrics.rejectedAtWaiterLimit();
                return tooManyWaiters();
            }
            var waiter = new CompletableFuture<AwsCredentialsIdentity>();
            waiters.add(waiter);
            waiter.whenComplete((identity, error) -> removeWaiter(waiter));
            if (closed) {
                waiter.completeExceptionally(abandonedFailure());
                return waiter;
            }
            if (outcome.get() != null) {
                removeWaiter(waiter);
                return null;
            }
            return waiter;
        }

        private void removeWaiter(CompletableFuture<AwsCredentialsIdentity> waiter) {
            if (waiters.remove(waiter)) {
                activeWaiters.decrementAndGet();
            }
        }

        private boolean isDone() {
            return outcome.get() != null;
        }

        private void complete(AwsCredentialsIdentity identity, Throwable error) {
            var settled = new Outcome(identity, error);
            if (!outcome.compareAndSet(null, settled)) {
                return;
            }
            waiters.forEach(waiter -> deliver(waiter, settled));
        }

        private void abandon(ObjectStoreException failure) {
            outcome.compareAndSet(null, new Outcome(null, failure));
            waiters.forEach(waiter -> waiter.completeExceptionally(failure));
        }

        private void deliver(CompletableFuture<AwsCredentialsIdentity> waiter, Outcome settled) {
            if (settled.error != null) {
                waiter.completeExceptionally(settled.error);
            } else if (closed) {
                waiter.completeExceptionally(abandonedFailure());
            } else {
                waiter.complete(settled.identity);
            }
        }

        private record Outcome(AwsCredentialsIdentity identity, Throwable error) {
        }
    }
}
