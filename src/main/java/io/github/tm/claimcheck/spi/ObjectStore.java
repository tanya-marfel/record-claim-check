/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

/**
 * Live, asynchronous object store handle returned by {@link ObjectStoreFactory} (ADR 0007, ADR 0010).
 *
 * <p>Implementations must never block the calling thread and must fail returned stages with
 * {@link ObjectStoreException} carrying an {@link ObjectStoreException.Reason}. The store
 * intentionally provides no delete operation (ADR 0005).
 *
 * <p>Every operation takes the time its caller will wait. The returned stage must complete by then,
 * failing with {@link ObjectStoreException.Reason#TIMEOUT} if the operation has not finished, and
 * the store must abandon the transfer rather than let it run on (ADR 0012).
 */
public interface ObjectStore extends AutoCloseable {

    /**
     * Uploads {@code value} under {@code objectKey} in {@code target} without blocking the caller.
     * Repeated uploads for the same target and key overwrite the object in place.
     *
     * @param timeout how long the caller waits; with none left, the stage fails with
     *     {@link ObjectStoreException.Reason#TIMEOUT}
     */
    CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value, Duration timeout);

    /**
     * Downloads the bytes stored under {@code objectKey} in {@code target} without blocking the caller.
     * Fails the returned stage with {@link ObjectStoreException.Reason#NOT_FOUND} when the object is missing.
     *
     * <p>{@code maxBytes} is the largest payload the caller will accept, taken from the claim-check
     * envelope the record carries. Implementations must enforce it while the object is being
     * received and must never buffer more than that, so an object that is larger than the record
     * claims cannot exhaust proxy memory. Exceeding it fails the stage with
     * {@link ObjectStoreException.Reason#OTHER} rather than returning a truncated payload.
     *
     * @param maxBytes maximum number of bytes to accept, never negative
     * @param timeout how long the caller waits; with none left, the stage fails with
     *     {@link ObjectStoreException.Reason#TIMEOUT}
     */
    CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes, Duration timeout);

    /**
     * Releases any clients, executors, and credentials providers owned by this store.
     * Invoked from {@code FilterFactory.close}.
     */
    @Override
    void close();
}
