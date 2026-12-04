/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.concurrent.CompletionStage;

/**
 * Live, asynchronous object store handle returned by {@link ObjectStoreFactory} (ADR 0007, ADR 0010).
 *
 * <p>Implementations must never block the calling thread and must fail returned stages with
 * {@link ObjectStoreException} carrying an {@link ObjectStoreException.Reason}. The store
 * intentionally provides no delete operation (ADR 0005).
 */
public interface ObjectStore extends AutoCloseable {

    /**
     * Uploads {@code value} under {@code objectKey} in {@code target} without blocking the caller.
     * Repeated uploads for the same target and key overwrite the object in place.
     */
    CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value);

    /**
     * Downloads the bytes stored under {@code objectKey} in {@code target} without blocking the caller.
     * Fails the returned stage with {@link ObjectStoreException.Reason#NOT_FOUND} when the object is missing.
     */
    CompletionStage<byte[]> get(StorageTarget target, String objectKey);

    /**
     * Releases any clients, executors, and credentials providers owned by this store.
     * Invoked from {@code FilterFactory.close}.
     */
    @Override
    void close();
}
