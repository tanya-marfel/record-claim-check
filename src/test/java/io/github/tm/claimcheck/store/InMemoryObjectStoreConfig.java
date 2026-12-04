/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

/**
 * Test-only configuration for {@link InMemoryObjectStore}.
 *
 * @param storeId optional registry identifier allowing an in-VM integration test and the
 *                proxy-instantiated plugin to share the same backing store (nullable)
 */
public record InMemoryObjectStoreConfig(String storeId) {

    public InMemoryObjectStoreConfig {
        if (storeId != null && storeId.isBlank()) {
            throw new IllegalArgumentException("storeId must not be blank when present");
        }
    }

    @Override
    public String toString() {
        // Do not log plugin configuration values (ADR 0010).
        return "InMemoryObjectStoreConfig[redacted]";
    }
}
