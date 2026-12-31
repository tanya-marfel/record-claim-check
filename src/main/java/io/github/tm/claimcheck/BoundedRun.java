/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Runs a step for each item in order, with a bounded number of steps unfinished at a time. A step
 * that yields {@code false} stops further steps from starting. The run completes once every step
 * that started has, so no step is left working when its caller carries on.
 *
 * <p>Steps must start and complete on one thread, as they do on the filter dispatch thread. A stage
 * may refuse {@link CompletionStage#toCompletableFuture()}, so only callbacks are registered on it.
 * Steps that complete at once are looped over, so a long list does not build a deep call stack.
 */
final class BoundedRun<T> {

    private final Iterator<T> pending;
    private final int maxUnfinished;
    private final Function<T, CompletionStage<Boolean>> step;
    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private int unfinished;
    private boolean stopped;
    private boolean starting;
    private Throwable failure;

    private BoundedRun(Iterator<T> pending, int maxUnfinished, Function<T, CompletionStage<Boolean>> step) {
        this.pending = pending;
        this.maxUnfinished = maxUnfinished;
        this.step = step;
    }

    static <T> CompletionStage<Void> over(
            List<T> items, int maxUnfinished, Function<T, CompletionStage<Boolean>> step) {
        var run = new BoundedRun<>(items.iterator(), maxUnfinished, step);
        run.startMore();
        return run.finished;
    }

    private void startMore() {
        if (starting) {
            return;
        }
        starting = true;
        while (!stopped && unfinished < maxUnfinished && pending.hasNext()) {
            unfinished++;
            start(pending.next()).whenComplete(this::noteFinished);
        }
        starting = false;
        if (unfinished == 0) {
            finish();
        }
    }

    private CompletionStage<Boolean> start(T item) {
        try {
            return step.apply(item);
        } catch (RuntimeException e) {
            return CompletableFuture.failedStage(e);
        }
    }

    private void noteFinished(Boolean startMoreSteps, Throwable thrown) {
        unfinished--;
        if (thrown != null) {
            failure = thrown;
        }
        stopped = stopped || thrown != null || !startMoreSteps;
        startMore();
    }

    private void finish() {
        if (failure == null) {
            finished.complete(null);
        } else {
            finished.completeExceptionally(failure);
        }
    }
}
