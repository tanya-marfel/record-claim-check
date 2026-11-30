/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TopicMatcherTest {

    @ParameterizedTest(name = "pattern \"{0}\" matches topic \"{1}\"")
    @CsvSource({
            "orders.large, orders.large",
            "orders.*, orders.large",
            "orders.*, orders.",
            "orders.*, orders.eu.large",
            "*, anything",
            "***, anything",
            "*.large, orders.large",
            "orders.*.v1, orders.eu.v1",
            "orders.v?.large, orders.v1.large",
            "a*b*c, axbyc",
            "a*b*c, abc"
    })
    void matchesExpectedTopics(String pattern, String topic) {
        assertTrue(TopicMatcher.matches(pattern, topic));
    }

    @ParameterizedTest(name = "pattern \"{0}\" does not match topic \"{1}\"")
    @CsvSource({
            "orders.large, ordersXlarge",
            "orders.large, orders.small",
            "orders.*, orders",
            "orders.*, payments.large",
            "orders.v?.large, orders.v10.large",
            "orders.v?.large, orders.v.large",
            "*.large, orders.large.v2",
            "a*b*c, abx"
    })
    void rejectsNonMatchingTopics(String pattern, String topic) {
        assertFalse(TopicMatcher.matches(pattern, topic));
    }

    @ParameterizedTest(name = "owner \"{0}\" covers mapping pattern \"{1}\"")
    @CsvSource({
            "orders.large, orders.large",
            "orders.*, orders.large",
            "orders.*, orders.*",
            "orders.*, orders.v?.large",
            "orders.*, orders.*.v1",
            "*, *",
            "*, orders.*",
            "*, orders.large",
            "a*b, ab",
            "a*b, a?b",
            "a*b, a*c*b",
            "a*b*c, a*bc",
            "a*a, a*a*a",
            "*a*, *a*b*",
            "??*, ab",
            "??*, a*b",
            "??*, a?b",
            "a??*, a*bc"
    })
    void coversContainedPatterns(String ownerPattern, String mappingPattern) {
        assertTrue(TopicMatcher.covers(ownerPattern, mappingPattern));
    }

    @ParameterizedTest(name = "owner \"{0}\" does not cover mapping pattern \"{1}\"")
    @CsvSource({
            "orders.large, orders.small",
            "orders.large, orders.*",
            "orders.*, *",
            "orders.*, orders*",
            "orders.*, orders",
            "orders.*, payments.large",
            "orders.*, *.large",
            "a?b, a*b",
            "a?b, ab",
            "a?b, axxb",
            "a*b, a*b*",
            "a*b*c, a*b",
            "*a*, *b*",
            "??*, a*",
            "a?*, a*",
            "ab, a*b"
    })
    void rejectsUncoveredPatterns(String ownerPattern, String mappingPattern) {
        assertFalse(TopicMatcher.covers(ownerPattern, mappingPattern));
    }

    @Test
    void topicOwnershipChecksAllowedPatterns() {
        var ownership = new TopicOwnership("team-orders", List.of("orders.*", "returns.large"));

        assertTrue(ownership.allows("orders.large"));
        assertTrue(ownership.allows("orders.eu.*"));
        assertTrue(ownership.allows("returns.large"));
        assertFalse(ownership.allows("returns.*"));
        assertFalse(ownership.allows("payments.large"));
        assertFalse(ownership.allows("*"));
    }

    @Test
    void topicOwnershipAllowsEmptyTopicList() {
        var ownership = new TopicOwnership("team-none", List.of());

        assertFalse(ownership.allows("orders.large"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   ", " team-orders", "team-orders " })
    void topicOwnershipRejectsBlankNamespace(String namespace) {
        assertThrows(IllegalArgumentException.class, () -> new TopicOwnership(namespace, List.of("orders.*")));
    }

    @Test
    void topicOwnershipRejectsInvalidPatterns() {
        assertThrows(IllegalArgumentException.class, () -> new TopicOwnership("team-orders", null));
        assertThrows(IllegalArgumentException.class, () -> new TopicOwnership("team-orders", List.of("orders/bad")));
        assertThrows(IllegalArgumentException.class, () -> new TopicOwnership("team-orders", List.of("..")));
    }
}
