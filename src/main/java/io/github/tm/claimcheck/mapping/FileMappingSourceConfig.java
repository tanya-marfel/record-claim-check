/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

/**
 * Configuration for {@link FileMappingSource}.
 *
 * @param path path of the YAML file listing storage mappings
 */
public record FileMappingSourceConfig(String path) {

    public FileMappingSourceConfig {
        if (path == null || path.isBlank()) {
            throw new IllegalArgumentException("path must not be blank");
        }
    }

    @Override
    public String toString() {
        // Do not log plugin configuration values (ADR 0010).
        return "FileMappingSourceConfig[redacted]";
    }
}
