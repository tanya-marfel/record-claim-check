/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/**
 * The partitions of one connection that wait for a turn, longest waiting first.
 *
 * <p>An incremental fetch response can leave a partition out for a while, so an absent partition
 * keeps its turn. Partitions that a consumer stopped fetching never return, so only a limited
 * number of absent ones are remembered. Those absent longest are forgotten first.
 */
final class WaitingTurns<K> {

    private final int maxAbsent;
    private final LinkedHashSet<K> waiting = new LinkedHashSet<>();
    private final LinkedHashSet<K> absent = new LinkedHashSet<>();

    WaitingTurns(int maxAbsent) {
        this.maxAbsent = maxAbsent;
    }

    boolean isEmpty() {
        return waiting.isEmpty();
    }

    void noteResponse(Set<K> present) {
        absent.removeAll(present);
        for (var key : waiting.reversed()) {
            if (!present.contains(key)) {
                absent.add(key);
            }
        }
        while (absent.size() > maxAbsent) {
            stopWaiting(absent.getFirst());
        }
    }

    void startWaiting(K key) {
        waiting.add(key);
    }

    void stopWaiting(K key) {
        waiting.remove(key);
        absent.remove(key);
    }

    <T> List<T> longestWaitingFirst(List<T> items, Function<T, K> keyOf) {
        var turns = new HashMap<K, Integer>();
        for (var key : waiting) {
            turns.put(key, turns.size());
        }
        return items.stream()
                .sorted(Comparator.comparingInt(item -> turns.getOrDefault(keyOf.apply(item), turns.size())))
                .toList();
    }
}
