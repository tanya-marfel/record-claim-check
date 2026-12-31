/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.StorageTarget;
import io.github.tm.claimcheck.store.InMemoryObjectStore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MeteredObjectStoreTest {

    private static final StorageTarget TARGET = new StorageTarget(
            "orders-store", "example-claim-checks-orders", "eu-west-1",
            "arn:aws:iam::111122223333:role/claim-check/orders", "111122223333", null, "orders.large");
    private static final String KEY = "orders.large/abc";
    private static final byte[] VALUE = { 1, 2, 3 };
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private final MockClock clock = new MockClock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    private final InMemoryObjectStore.Handle store = InMemoryObjectStore.newStandalone();
    private final ClaimCheckMetrics metrics = new ClaimCheckMetrics(registry);
    private final MeteredObjectStore metered = new MeteredObjectStore(store, metrics);

    @AfterEach
    void closeStore() {
        store.close();
    }

    @Test
    void countsSuccessfulUploadsAndDownloadsSeparately() {
        put();
        var downloaded = get();

        assertArrayEquals(VALUE, downloaded);
        assertEquals(1, calls("put", "success"));
        assertEquals(1, calls("get", "success"));
    }

    @Test
    void timesACallUntilItsStageCompletes() {
        store.delayPuts(true);
        var pending = startPut();

        clock.add(Duration.ofSeconds(2));
        store.completeNextPendingPut();
        pending.toCompletableFuture().join();

        assertEquals(2, secondsSpent("put", "success"));
    }

    @ParameterizedTest
    @CsvSource({
            "NOT_FOUND, not_found",
            "ACCESS_DENIED, access_denied",
            "THROTTLED_OR_UNAVAILABLE, throttled_or_unavailable",
            "TIMEOUT, timeout",
            "OTHER, other"
    })
    void countsAFailedCallUnderItsReasonAndPassesTheFailureOn(
            ObjectStoreException.Reason reason, String outcome) {
        store.failAllGets(reason);

        var failure = assertThrows(CompletionException.class, this::get);

        assertEquals(reason, ((ObjectStoreException) ClaimCheckSupport.unwrap(failure)).reason());
        assertEquals(1, calls("get", outcome));
        assertEquals(0, calls("get", "success"));
    }

    @Test
    void countsAFailureThatIsNotAStoreExceptionAsOther() {
        var broken = meteredStoreAnswering(CompletableFuture.failedFuture(new IllegalStateException("broken")));

        var pending = broken.put(TARGET, KEY, VALUE, TIMEOUT).toCompletableFuture();

        assertThrows(CompletionException.class, pending::join);
        assertEquals(1, calls("put", "other"));
    }

    @Test
    void countsACallThatThrowsAsOtherAndRethrows() {
        var failure = new IllegalStateException("broken");
        var broken = meteredStoreThrowing(failure);

        var thrown = assertThrows(IllegalStateException.class, () -> broken.put(TARGET, KEY, VALUE, TIMEOUT));

        assertSame(failure, thrown);
        assertEquals(1, calls("put", "other"));
    }

    @Test
    void countsACallThatReturnsNoStageAsOther() {
        var broken = meteredStoreAnswering(null);

        assertThrows(NullPointerException.class, () -> broken.get(TARGET, KEY, VALUE.length, TIMEOUT));

        assertEquals(1, calls("get", "other"));
    }

    @Test
    void publishesDurationBucketsUpToTheTimeLimit() {
        var buckets = Arrays.stream(timer("put", "success").takeSnapshot().histogramCounts())
                .map(bucket -> (long) bucket.bucket(TimeUnit.MILLISECONDS))
                .toList();

        assertEquals(List.of(25L, 50L, 100L, 250L, 500L, 1_000L, 2_500L, 5_000L, 10_000L, 15_000L), buckets);
    }

    @Test
    void closesTheStoreItMeters() {
        metered.close();

        assertTrue(store.isClosed());
    }

    private void put() {
        startPut().toCompletableFuture().join();
    }

    private CompletionStage<Void> startPut() {
        return metered.put(TARGET, KEY, VALUE, TIMEOUT);
    }

    private byte[] get() {
        return metered.get(TARGET, KEY, VALUE.length, TIMEOUT).toCompletableFuture().join();
    }

    private MeteredObjectStore meteredStoreAnswering(CompletionStage<?> stage) {
        return meteredStoreBehaving(() -> stage);
    }

    private MeteredObjectStore meteredStoreThrowing(RuntimeException failure) {
        return meteredStoreBehaving(() -> {
            throw failure;
        });
    }

    private MeteredObjectStore meteredStoreBehaving(Supplier<Object> behaviour) {
        var delegate = (ObjectStore) Proxy.newProxyInstance(
                ObjectStore.class.getClassLoader(),
                new Class<?>[] { ObjectStore.class },
                (proxy, method, args) -> behaviour.get());
        return new MeteredObjectStore(delegate, metrics);
    }

    private long calls(String operation, String outcome) {
        return timer(operation, outcome).count();
    }

    private double secondsSpent(String operation, String outcome) {
        return timer(operation, outcome).totalTime(TimeUnit.SECONDS);
    }

    private Timer timer(String operation, String outcome) {
        return registry.get("claim_check_store_call_duration")
                .tag("operation", operation)
                .tag("outcome", outcome)
                .timer();
    }
}
