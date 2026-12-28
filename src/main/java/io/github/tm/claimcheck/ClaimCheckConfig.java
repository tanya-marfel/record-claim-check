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
 * @param maxFetchRestoredBytes   most bytes one fetch response restores (defaults to 64 MiB)
 * @param maxFetchRestoredRecords most record values one fetch response restores (defaults to 500)
 */
public record ClaimCheckConfig(
        @PluginImplName(MappingSourceFactory.class) @JsonProperty(required = true) String mappingSource,
        @PluginImplConfig(implNameProperty = "mappingSource") Object mappingSourceConfig,
        @PluginImplName(ObjectStoreFactory.class) @JsonProperty(required = true) String objectStore,
        @PluginImplConfig(implNameProperty = "objectStore") Object objectStoreConfig,
        @JsonProperty(required = true) List<TopicOwnership> topicOwnership,
        @JsonProperty Long thresholdBytes,
        @JsonProperty Long maxValueBytes,
        @JsonProperty Long maxFetchRestoredBytes,
        @JsonProperty Integer maxFetchRestoredRecords
) {

    public static final long DEFAULT_THRESHOLD_BYTES = 1_048_576L;
    public static final long DEFAULT_MAX_VALUE_BYTES = 16_777_216L;

    public ClaimCheckConfig {
        ClaimCheckSupport.requireNonBlank(mappingSource, "mappingSource");
        ClaimCheckSupport.requireNonBlank(objectStore, "objectStore");
        ClaimCheckSupport.requireArgument(topicOwnership != null, "topicOwnership", "must not be null");
        ClaimCheckSupport.requireArgument(
                topicOwnership.stream().noneMatch(Objects::isNull),
                "topicOwnership",
                "must not contain null entries"
        );
        topicOwnership = List.copyOf(topicOwnership);

        thresholdBytes = thresholdBytes == null ? DEFAULT_THRESHOLD_BYTES : thresholdBytes;
        maxValueBytes = maxValueBytes == null ? DEFAULT_MAX_VALUE_BYTES : maxValueBytes;
        ClaimCheckSupport.validateSizeBounds(thresholdBytes, "thresholdBytes", maxValueBytes);

        maxFetchRestoredBytes = maxFetchRestoredBytes == null
                ? FetchLimits.DEFAULT_MAX_RESTORED_BYTES
                : maxFetchRestoredBytes;
        maxFetchRestoredRecords = maxFetchRestoredRecords == null
                ? FetchLimits.DEFAULT_MAX_RESTORED_RECORDS
                : maxFetchRestoredRecords;
        new FetchLimits(maxFetchRestoredBytes, maxFetchRestoredRecords);
    }

    FetchLimits fetchLimits() {
        return new FetchLimits(maxFetchRestoredBytes, maxFetchRestoredRecords);
    }

    @Override
    public String toString() {
        // Never log plugin configuration objects (ADR 0010).
        return "ClaimCheckConfig[mappingSource=" + mappingSource
                + ", objectStore=" + objectStore
                + ", thresholdBytes=" + thresholdBytes
                + ", maxValueBytes=" + maxValueBytes
                + ", maxFetchRestoredBytes=" + maxFetchRestoredBytes
                + ", maxFetchRestoredRecords=" + maxFetchRestoredRecords + "]";
    }
}
