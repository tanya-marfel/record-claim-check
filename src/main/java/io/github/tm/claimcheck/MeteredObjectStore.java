/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

import io.github.tm.claimcheck.ClaimCheckMetrics.StoreOperation;
import io.github.tm.claimcheck.ClaimCheckMetrics.StoreOutcome;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Times every call to an {@link ObjectStore} and records how it ended, whichever plugin implements
 * the store.
 */
final class MeteredObjectStore implements ObjectStore {

    private final ObjectStore delegate;
    private final ClaimCheckMetrics metrics;

    MeteredObjectStore(ObjectStore delegate, ClaimCheckMetrics metrics) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    @Override
    public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value, Duration timeout) {
        return metered(StoreOperation.PUT, () -> delegate.put(target, objectKey, value, timeout));
    }

    @Override
    public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes, Duration timeout) {
        return metered(StoreOperation.GET, () -> delegate.get(target, objectKey, maxBytes, timeout));
    }

    @Override
    public void close() {
        delegate.close();
    }

    private <T> CompletionStage<T> metered(StoreOperation operation, Supplier<CompletionStage<T>> call) {
        var sample = metrics.startStoreCall();
        CompletionStage<T> stage;
        try {
            stage = Objects.requireNonNull(call.get(), "objectStore returned null CompletionStage");
        } catch (RuntimeException e) {
            metrics.storeCallEnded(sample, operation, outcomeOf(e));
            throw e;
        }
        return stage.whenComplete(
                (result, failure) -> metrics.storeCallEnded(sample, operation, outcomeOf(failure)));
    }

    private static StoreOutcome outcomeOf(Throwable failure) {
        if (failure == null) {
            return StoreOutcome.SUCCESS;
        }
        return ClaimCheckSupport.unwrap(failure) instanceof ObjectStoreException storeException
                ? StoreOutcome.of(storeException.reason())
                : StoreOutcome.OTHER;
    }
}
