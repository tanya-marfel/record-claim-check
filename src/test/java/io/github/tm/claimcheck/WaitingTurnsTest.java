/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.List;
import java.util.Set;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WaitingTurnsTest {

    private final WaitingTurns<String> turns = new WaitingTurns<>(2);

    @Test
    void ordersTheLongestWaitingFirstAndKeepsTheOrderOfTheRest() {
        turns.startWaiting("c");
        turns.startWaiting("b");
        turns.startWaiting("c");

        assertEquals(List.of("c", "b", "a", "d"), inTurn("a", "b", "c", "d"));
    }

    @Test
    void forgetsTheTurnOfAPartitionThatStoppedWaiting() {
        turns.startWaiting("b");
        turns.stopWaiting("b");

        assertEquals(List.of("a", "b"), inTurn("a", "b"));
    }

    @Test
    void forgetsThePartitionsAbsentLongestBeyondTheLimit() {
        turns.startWaiting("a");
        turns.startWaiting("b");
        turns.startWaiting("c");

        turns.noteResponse(Set.of("b", "c"));
        turns.noteResponse(Set.of("c"));
        turns.noteResponse(Set.of());

        assertEquals(List.of("b", "c", "a"), inTurn("a", "b", "c"));
    }

    @Test
    void amongPartitionsAbsentEquallyLongForgetsTheLatestInLine() {
        turns.startWaiting("a");
        turns.startWaiting("b");
        turns.startWaiting("c");

        turns.noteResponse(Set.of());

        assertEquals(List.of("a", "b", "c"), inTurn("c", "b", "a"));
    }

    @Test
    void aPartitionThatReturnsNoLongerCountsAsAbsent() {
        turns.startWaiting("a");
        turns.startWaiting("b");
        turns.startWaiting("c");

        turns.noteResponse(Set.of("b", "c"));
        turns.noteResponse(Set.of("a", "c"));
        turns.noteResponse(Set.of("a"));

        assertEquals(List.of("a", "b", "c"), inTurn("c", "b", "a"));
    }

    private List<String> inTurn(String... partitions) {
        return turns.longestWaitingFirst(List.of(partitions), Function.identity());
    }
}
