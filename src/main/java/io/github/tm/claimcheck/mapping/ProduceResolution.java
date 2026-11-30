/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.List;
import java.util.Objects;

/**
 * Outcome of resolving a topic for produce.
 */
public sealed interface ProduceResolution {

    /**
     * Exactly one {@link MappingState#ACTIVE} mapping covers the topic.
     */
    record Found(StorageMapping mapping) implements ProduceResolution {
        public Found {
            Objects.requireNonNull(mapping, "mapping");
        }
    }

    /**
     * No {@link MappingState#ACTIVE} mapping covers the topic; produce passes through unchanged.
     */
    record Unmapped() implements ProduceResolution {
    }

    /**
     * Multiple {@link MappingState#ACTIVE} mappings cover the topic; produce must fail closed
     * with {@code REQUEST_TIMED_OUT} until the conflict is removed.
     */
    record Conflict(List<StorageMapping> mappings) implements ProduceResolution {
        public Conflict {
            Objects.requireNonNull(mappings, "mappings");
            mappings = List.copyOf(mappings);
        }
    }
}
