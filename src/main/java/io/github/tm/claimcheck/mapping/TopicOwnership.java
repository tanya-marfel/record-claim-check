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
 * Proxy-wide ownership rule declaring which topics or topic patterns a namespace may register.
 */
public record TopicOwnership(String namespace, List<String> topics) {

    public TopicOwnership {
        if (namespace == null || namespace.isBlank() || !namespace.equals(namespace.trim())) {
            throw new IllegalArgumentException("namespace must not be blank");
        }
        if (topics == null) {
            throw new IllegalArgumentException("topics must not be null");
        }
        for (String topic : topics) {
            if (!TopicMatcher.isValidTopicPattern(topic)) {
                throw new IllegalArgumentException("invalid topic ownership pattern");
            }
        }
        topics = List.copyOf(topics);
    }

    /**
     * Returns {@code true} if this ownership rule allows registering {@code topicOrPattern}.
     */
    public boolean allows(String topicOrPattern) {
        Objects.requireNonNull(topicOrPattern, "topicOrPattern");
        for (String ownerPattern : topics) {
            if (TopicMatcher.covers(ownerPattern, topicOrPattern)) {
                return true;
            }
        }
        return false;
    }
}
