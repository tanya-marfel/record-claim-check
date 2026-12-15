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
 * The AWS resources a single {@link S3Store} operation needs: the client for a
 * {@link StorageTarget}'s region and the credentials that assume that target's role.
 *
 * <p>They are handed over together because they are created together. Asking for them one at a
 * time would mean two lookups per operation, and a miss on the second after the first had already
 * decided the request could proceed on the calling thread.
 */
record S3Access(S3AsyncClient client, IdentityProvider<AwsCredentialsIdentity> credentials) {
}
