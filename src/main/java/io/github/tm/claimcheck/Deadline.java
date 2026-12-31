/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * The time the topic name lookup and store calls of one produce request or fetch response have
 * left. Kroxylicious closes the connection when a filter takes longer than 20 s, so their budget is
 * below that (ADR 0012).
 */
record Deadline(long endNanos, LongSupplier nanoTime) {

    static Deadline after(Duration budget, LongSupplier nanoTime) {
        return new Deadline(nanoTime.getAsLong() + budget.toNanos(), nanoTime);
    }

    Duration timeLeft() {
        return Duration.ofNanos(Math.max(0, endNanos - nanoTime.getAsLong()));
    }

    /**
     * Timeouts are set in whole milliseconds, so a call can end just before the deadline. Less than
     * one millisecond left therefore counts as passed.
     */
    boolean hasPassed() {
        return timeLeft().toMillis() == 0;
    }
}
