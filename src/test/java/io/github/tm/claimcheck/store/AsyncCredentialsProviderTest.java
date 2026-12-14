/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AsyncCredentialsProviderTest {

    private static final AwsBasicCredentials CREDENTIALS =
            AwsBasicCredentials.create("test-access-key", "test-secret-key");

    @Test
    void resolvesOnTheExecutorRatherThanTheCallingThread() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            var resolvingThread = new AtomicReference<Thread>();
            var provider = new AsyncCredentialsProvider(
                    () -> {
                        resolvingThread.set(Thread.currentThread());
                        return CREDENTIALS;
                    },
                    executor);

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
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, saturated);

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
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, saturated);

        var stage = provider.resolveIdentity(ResolveIdentityRequest.builder().build());

        assertTrue(stage.isCompletedExceptionally(),
                "the SDK resolves identities from an event loop, so the failure belongs on the stage");
    }

    @Test
    void reportsTheAwsCredentialsIdentityType() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, Runnable::run);

        assertEquals(AwsCredentialsIdentity.class, provider.identityType());
    }

    @Test
    void closeReleasesACloseableDelegateOnlyOnce() {
        var delegate = new CloseableProvider();
        var provider = new AsyncCredentialsProvider(delegate, Runnable::run);

        assertFalse(delegate.closed);
        provider.close();

        assertTrue(delegate.closed);
    }

    @Test
    void closeToleratesADelegateThatIsNotCloseable() {
        var provider = new AsyncCredentialsProvider(() -> CREDENTIALS, Runnable::run);

        provider.close();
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
