/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.Objects;

/**
 * Outcome of resolving {@code (topic, storageId)} for fetch.
 *
 * <p>Distinguishes unknown storage IDs (which map to {@code UNKNOWN_SERVER_ERROR}) from known
 * storage IDs that do not cover the topic being read (which map to {@code CORRUPT_MESSAGE}).
 */
public sealed interface FetchResolution {

    /**
     * The storage ID names a known mapping ({@code ACTIVE} or {@code READ_ONLY}) that covers the topic.
     */
    record Found(StorageMapping mapping) implements FetchResolution {
        public Found {
            Objects.requireNonNull(mapping, "mapping");
        }
    }

    /**
     * No known mapping has the requested storage ID (maps to {@code UNKNOWN_SERVER_ERROR}).
     */
    record UnknownStorageId(String storageId) implements FetchResolution {
        public UnknownStorageId {
            Objects.requireNonNull(storageId, "storageId");
        }
    }

    /**
     * A mapping with {@code storageId} exists, but it does not cover {@code topic}
     * (maps to {@code CORRUPT_MESSAGE}).
     */
    record TopicNotCovered(String storageId, String topic) implements FetchResolution {
        public TopicNotCovered {
            Objects.requireNonNull(storageId, "storageId");
            Objects.requireNonNull(topic, "topic");
        }
    }
}
