/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProxyIdentityTest {

    private static final AwsCredentials CREDENTIALS =
            AwsBasicCredentials.create("test-access-key", "test-secret-key");

    private static final long PATIENCE_SECONDS = 30;
    private static final long BACKOFF_NANOS = SdkEndpointPolicy.REJECTION_BACKOFF.toNanos();

    private final AtomicLong now = new AtomicLong();
    private final SdkEndpointPolicy policy = new SdkEndpointPolicy(false, now::get, reason -> {
    });
    private final List<FakeProvider> created = new ArrayList<>();

    @Test
    void aProviderThatHadARequestRefusedIsReplacedOnceTheBackoffEnds() {
        var identity = identity(true);
        created.getFirst().sends("http");
        assertThrows(IllegalStateException.class, identity::resolveCredentials);
        created.getFirst().sends("https");
        now.addAndGet(BACKOFF_NANOS - 1);
        identity.resolveCredentials();
        assertEquals(1, created.size());
        now.addAndGet(1);

        identity.resolveCredentials();

        assertEquals(2, created.size());
        assertEquals(1, created.getFirst().closes.get());
        assertEquals(0, created.getLast().closes.get());
    }

    @Test
    void aProviderWithoutARefusalIsKept() {
        var identity = identity(true);
        identity.resolveCredentials();
        now.addAndGet(BACKOFF_NANOS);

        identity.resolveCredentials();

        assertEquals(1, created.size());
    }

    @Test
    void aReplacedProviderIsClosedOnlyOnceNothingIsResolvingThroughIt() {
        var identity = identity(true);
        var first = created.getFirst();
        first.sends("http");
        assertThrows(IllegalStateException.class, identity::resolveCredentials);
        var entered = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        first.resolvesBy(() -> {
            entered.countDown();
            await(finish);
            return CREDENTIALS;
        });
        var inFlight = CompletableFuture.supplyAsync(identity::resolveCredentials);
        await(entered);
        now.addAndGet(BACKOFF_NANOS);

        identity.resolveCredentials();
        var closedWhileInUse = first.closes.get();
        finish.countDown();
        inFlight.orTimeout(PATIENCE_SECONDS, TimeUnit.SECONDS).join();

        assertEquals(0, closedWhileInUse);
        assertEquals(1, first.closes.get());
    }

    @Test
    void disposingTwiceClosesAnOwnedProviderOnce() {
        var identity = identity(true);

        identity.dispose();
        identity.dispose();

        assertEquals(1, created.getFirst().closes.get());
    }

    @Test
    void aResolutionArrivingAfterDisposalIsRefusedAndTheClosedProviderIsLeftAlone() {
        var identity = identity(true);
        var resolutions = new AtomicInteger();
        created.getFirst().resolvesBy(() -> {
            resolutions.incrementAndGet();
            return CREDENTIALS;
        });
        identity.dispose();

        assertThrows(IllegalStateException.class, identity::resolveCredentials);

        assertEquals(0, resolutions.get(), "a closed provider was asked to resolve");
        assertEquals(1, created.getFirst().closes.get(), "a closed provider was closed again");
    }

    @Test
    void aSuppliedProviderIsNeverClosed() {
        var identity = identity(false);
        created.getFirst().sends("http");
        assertThrows(IllegalStateException.class, identity::resolveCredentials);
        now.addAndGet(BACKOFF_NANOS);
        identity.resolveCredentials();

        identity.dispose();

        assertTrue(created.stream().allMatch(provider -> provider.closes.get() == 0));
    }

    private ProxyIdentity identity(boolean owned) {
        return new ProxyIdentity(() -> {
            var provider = new FakeProvider();
            created.add(provider);
            return provider;
        }, owned, policy, now::get);
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(PATIENCE_SECONDS, TimeUnit.SECONDS), "the other thread did not arrive");
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static final class FakeProvider implements AwsCredentialsProvider, SdkAutoCloseable {

        private final AtomicInteger closes = new AtomicInteger();
        private volatile Supplier<AwsCredentials> resolution = () -> CREDENTIALS;

        void sends(String protocol) {
            resolution = () -> {
                ProxyIdentityTransportGuard.check(protocol);
                return CREDENTIALS;
            };
        }

        void resolvesBy(Supplier<AwsCredentials> replacement) {
            resolution = replacement;
        }

        @Override
        public AwsCredentials resolveCredentials() {
            return resolution.get();
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }
}
