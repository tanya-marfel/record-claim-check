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
 */
final class AsyncCredentialsProvider implements IdentityProvider<AwsCredentialsIdentity>, AutoCloseable {

    private final AwsCredentialsProvider delegate;
    private final Executor executor;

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
        try {
            return CompletableFuture.supplyAsync(delegate::resolveCredentials, executor);
        } catch (RejectedExecutionException e) {
            return resolverQueueFull();
        }
    }

    /**
     * Reports a shed request on the returned stage rather than by throwing: the caller is an SDK
     * identity resolution that may run on an event loop, and a failed stage keeps the failure on
     * the request's own path.
     */
    private static CompletableFuture<AwsCredentialsIdentity> resolverQueueFull() {
        return CompletableFuture.failedFuture(new ObjectStoreException(
                Reason.THROTTLED_OR_UNAVAILABLE,
                "credential resolution rejected: resolver queue is full"));
    }

    @Override
    public void close() {
        if (delegate instanceof SdkAutoCloseable closeable) {
            closeable.close();
        }
    }
}
