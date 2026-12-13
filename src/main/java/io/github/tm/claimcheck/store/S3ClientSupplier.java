/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Supplies the S3 client and the assumed-role credentials for a resolved {@link StorageTarget}.
 *
 * <p>Separating this from {@link S3Store} keeps request construction, bucket-owner enforcement,
 * and failure mapping testable without AWS credentials or a network (ADR 0007).
 */
interface S3ClientSupplier extends AutoCloseable {

    /**
     * Returns the client for {@code target}'s region, creating it on first use.
     */
    S3AsyncClient clientFor(StorageTarget target);

    /**
     * Returns the credentials provider that assumes {@code target}'s role, created on first use.
     * The returned provider must never block the calling thread (ADR 0007, ADR 0009).
     */
    IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target);

    @Override
    void close();
}
