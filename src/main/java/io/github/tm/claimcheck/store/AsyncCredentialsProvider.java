/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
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

    private final AwsCredentialsProvider delegate;
    private final Executor executor;
    private final AtomicReference<CompletableFuture<AwsCredentialsIdentity>> underWay = new AtomicReference<>();

    private volatile boolean closed;

    AsyncCredentialsProvider(AwsCredentialsProvider delegate, Executor executor) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    @Override
    public Class<AwsCredentialsIdentity> identityType() {
        return AwsCredentialsIdentity.class;
    }

    @Override
    public CompletableFuture<? extends AwsCredentialsIdentity> resolveIdentity(ResolveIdentityRequest request) {
        if (closed) {
            return providerClosed();
        }
        var resolution = new CompletableFuture<AwsCredentialsIdentity>();
        var shared = underWay.compareAndExchange(null, resolution);
        if (shared != null) {
            return shared.copy();
        }
        start(resolution);
        return resolution.copy();
    }

    /**
     * Abandons {@code resolution} when this provider has closed in the meantime, so that a close
     * racing a resolution cannot leave one outstanding.
     */
    private void start(CompletableFuture<AwsCredentialsIdentity> resolution) {
        try {
            CompletableFuture.supplyAsync(delegate::resolveCredentials, executor)
                    .whenComplete((identity, error) -> settle(resolution, identity, error));
        } catch (RejectedExecutionException e) {
            settle(resolution, null, resolverQueueFull());
        }
        if (closed) {
            abandon(resolution);
        }
    }

    /**
     * Stops sharing {@code resolution} before completing it, so that a caller retrying as soon as
     * it fails starts a new one.
     */
    private void settle(
            CompletableFuture<AwsCredentialsIdentity> resolution, AwsCredentialsIdentity identity, Throwable error) {
        underWay.compareAndSet(resolution, null);
        if (error == null) {
            resolution.complete(identity);
        } else {
            resolution.completeExceptionally(error);
        }
    }

    /**
     * Fails a resolution that will never be answered. The reason is retriable: the provider is
     * going away, which is shutdown or eviction, not a verdict on the request.
     */
    private void abandon(CompletableFuture<AwsCredentialsIdentity> resolution) {
        settle(resolution, null, retriableFailure("abandoned: the provider is closed"));
    }

    private static CompletableFuture<AwsCredentialsIdentity> providerClosed() {
        return CompletableFuture.failedFuture(retriableFailure("refused: the provider is closed"));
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
        var outstanding = underWay.get();
        if (outstanding != null) {
            abandon(outstanding);
        }
        if (delegate instanceof SdkAutoCloseable closeable) {
            closeable.close();
        }
    }
}
