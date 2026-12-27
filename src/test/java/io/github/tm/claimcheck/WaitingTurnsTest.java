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
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;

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

    static Stream<Arguments> absences() {
        return Stream.of(
                argumentSet("forgets the partitions absent longest",
                        List.of(Set.of("b", "c"), Set.of("c"), Set.of()),
                        List.of("a", "b", "c"),
                        List.of("b", "c", "a")),
                argumentSet("among partitions absent equally long, forgets the latest in line",
                        List.of(Set.of()),
                        List.of("c", "b", "a"),
                        List.of("a", "b", "c")),
                argumentSet("a partition that returns no longer counts as absent",
                        List.of(Set.of("b", "c"), Set.of("a", "c"), Set.of("a")),
                        List.of("c", "b", "a"),
                        List.of("a", "b", "c")));
    }

    @ParameterizedTest
    @MethodSource("absences")
    void keepsTheTurnsOfNoMoreAbsentPartitionsThanTheLimit(
            List<Set<String>> responses, List<String> offered, List<String> expected) {
        turns.startWaiting("a");
        turns.startWaiting("b");
        turns.startWaiting("c");

        responses.forEach(turns::noteResponse);

        assertEquals(expected, turns.longestWaitingFirst(offered, Function.identity()));
    }

    private List<String> inTurn(String... partitions) {
        return turns.longestWaitingFirst(List.of(partitions), Function.identity());
    }
}
