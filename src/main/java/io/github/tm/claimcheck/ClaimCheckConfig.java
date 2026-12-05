/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

import io.github.tm.claimcheck.mapping.TopicOwnership;
import io.github.tm.claimcheck.spi.MappingSourceFactory;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;

/**
 * Proxy-wide configuration for the {@link ClaimCheck} filter (ADR 0008, ADR 0010).
 *
 * @param mappingSource       plugin name of the {@link MappingSourceFactory} implementation
 * @param mappingSourceConfig plugin-specific configuration for {@code mappingSource}
 * @param objectStore         plugin name of the {@link ObjectStoreFactory} implementation
 * @param objectStoreConfig   plugin-specific configuration for {@code objectStore}
 * @param topicOwnership      namespace-to-topic ownership rules enforced on every mapping
 * @param thresholdBytes      default offload threshold in bytes (defaults to 1 MiB)
 * @param maxValueBytes       maximum record value size allowed in bytes (defaults to 16 MiB)
 */
public record ClaimCheckConfig(
        @PluginImplName(MappingSourceFactory.class) @JsonProperty(required = true) String mappingSource,
        @PluginImplConfig(implNameProperty = "mappingSource") Object mappingSourceConfig,
        @PluginImplName(ObjectStoreFactory.class) @JsonProperty(required = true) String objectStore,
        @PluginImplConfig(implNameProperty = "objectStore") Object objectStoreConfig,
        @JsonProperty(required = true) List<TopicOwnership> topicOwnership,
        @JsonProperty Long thresholdBytes,
        @JsonProperty Long maxValueBytes
) {

    public static final long DEFAULT_THRESHOLD_BYTES = 1_048_576L;
    public static final long DEFAULT_MAX_VALUE_BYTES = 16_777_216L;

    public ClaimCheckConfig {
        requireNonBlank(mappingSource, "mappingSource");
        requireNonBlank(objectStore, "objectStore");
        if (topicOwnership == null) {
            throw new IllegalArgumentException("topicOwnership must not be null");
        }
        if (topicOwnership.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("topicOwnership must not contain null entries");
        }
        topicOwnership = List.copyOf(topicOwnership);

        thresholdBytes = thresholdBytes == null ? DEFAULT_THRESHOLD_BYTES : thresholdBytes;
        maxValueBytes = maxValueBytes == null ? DEFAULT_MAX_VALUE_BYTES : maxValueBytes;

        if (thresholdBytes <= 0) {
            throw new IllegalArgumentException("thresholdBytes must be positive");
        }
        if (maxValueBytes < thresholdBytes) {
            throw new IllegalArgumentException("maxValueBytes must be >= thresholdBytes");
        }
        if (maxValueBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("maxValueBytes must not exceed Integer.MAX_VALUE");
        }
    }

    @Override
    public String toString() {
        // Never log plugin configuration objects (ADR 0010).
        return "ClaimCheckConfig[mappingSource=" + mappingSource
                + ", objectStore=" + objectStore
                + ", thresholdBytes=" + thresholdBytes
                + ", maxValueBytes=" + maxValueBytes + "]";
    }

    private static void requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }
}
