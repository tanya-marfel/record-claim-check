/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedRunTest {

    private final List<CompletableFuture<Boolean>> started = new ArrayList<>();
    private final IllegalStateException stepFailure = new IllegalStateException("broken step");

    @Test
    void startsTheNextStepAsSoonAsOneFinishes() {
        var run = runTwoAtATimeOver(3);
        assertEquals(2, started.size());

        finish(0, true);
        assertEquals(3, started.size());
        finish(1, true);
        finish(2, true);

        assertTrue(isDone(run));
    }

    @Test
    void afterAStepSaysStopItWaitsForTheStartedOnesAndStartsNoMore() {
        var run = runTwoAtATimeOver(3);

        finish(0, false);
        assertFalse(isDone(run));
        finish(1, true);

        assertTrue(isDone(run));
        assertEquals(2, started.size());
    }

    @Test
    void failsOnceTheStartedStepsHaveFinished() {
        var run = runTwoAtATimeOver(3);
        fail(0);
        assertFalse(isDone(run));
        finish(1, true);

        assertFailedWithTheStepsFailure(run);
        assertEquals(2, started.size());
    }

    @Test
    void failsWhenAStepThrows() {
        var run = runAStepThatThrows();

        assertFailedWithTheStepsFailure(run);
    }

    @Test
    void completesAtOnceWithNothingToRun() {
        assertTrue(isDone(runTwoAtATimeOver(0)));
    }

    @Test
    void loopsOverStepsThatCompleteAtOnce() {
        var run = runStepsThatCompleteAtOnce(100_000);

        assertTrue(isDone(run));
    }

    private CompletionStage<Void> runTwoAtATimeOver(int items) {
        return BoundedRun.over(numbered(items), 2, item -> {
            var step = new CompletableFuture<Boolean>();
            started.add(step);
            return step;
        });
    }

    private CompletionStage<Void> runAStepThatThrows() {
        return BoundedRun.over(numbered(1), 2, item -> {
            throw stepFailure;
        });
    }

    private static CompletionStage<Void> runStepsThatCompleteAtOnce(int items) {
        return BoundedRun.over(numbered(items), 2, item -> CompletableFuture.completedFuture(true));
    }

    private static List<Integer> numbered(int items) {
        return IntStream.range(0, items).boxed().toList();
    }

    private void fail(int step) {
        started.get(step).completeExceptionally(stepFailure);
    }

    private void assertFailedWithTheStepsFailure(CompletionStage<Void> run) {
        var thrown = assertThrows(CompletionException.class, () -> run.toCompletableFuture().join());
        assertSame(stepFailure, thrown.getCause());
    }

    private void finish(int step, boolean startMoreSteps) {
        started.get(step).complete(startMoreSteps);
    }

    private static boolean isDone(CompletionStage<Void> run) {
        return run.toCompletableFuture().isDone();
    }
}
