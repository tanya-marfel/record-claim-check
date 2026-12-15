/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.concurrent.CompletionStage;

import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Supplies the S3 client and the assumed-role credentials for a resolved {@link StorageTarget}.
 *
 * <p>Separating this from {@link S3Store} keeps request construction, bucket-owner enforcement,
 * and failure mapping testable without AWS credentials or a network (ADR 0007).
 */
interface S3ClientSupplier extends AutoCloseable {

    /**
     * Returns the client and credentials for {@code target}, creating either on first use.
     *
     * <p>The stage is already complete when both are cached, which is every request after the
     * first for a region and topic. Otherwise creation happens on this supplier's own executor and
     * the stage completes there, because building an AWS client reads the shared configuration
     * profile from disk and starts an HTTP client, and resolving it under the cache's lock would
     * hold up every other lookup. Neither may happen on a proxy event loop (ADR 0007).
     *
     * <p>The stage fails rather than waits when creation cannot be accepted, so a cold-start burst
     * is shed retriably instead of queueing without limit.
     */
    CompletionStage<S3Access> accessFor(StorageTarget target);

    @Override
    void close();
}
