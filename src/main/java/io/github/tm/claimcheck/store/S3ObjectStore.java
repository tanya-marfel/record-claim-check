/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;

/**
 * Kroxylicious {@link ObjectStoreFactory} plugin backed by Amazon S3 (ADR 0007, ADR 0010).
 *
 * <p>Selected in the filter configuration as {@code objectStore: S3ObjectStore}. Bucket, region,
 * IAM role, and key prefix come from the per-topic storage mappings, not from this plugin's
 * configuration (ADR 0008).
 */
@Plugin(configType = S3ObjectStoreConfig.class)
public final class S3ObjectStore implements ObjectStoreFactory<S3ObjectStoreConfig> {

    public S3ObjectStore() {
        // Required by ServiceLoader / Kroxylicious plugin discovery.
    }

    @Override
    public ObjectStore create(S3ObjectStoreConfig config) {
        var effective = config == null ? S3ObjectStoreConfig.defaults() : config;
        return new S3Store(new S3Clients(effective));
    }
}
