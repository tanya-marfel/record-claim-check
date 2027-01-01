/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/** Latency samples in nanoseconds, safe to add from several threads. */
final class Latencies {

    private final List<Long> samples = Collections.synchronizedList(new ArrayList<>());

    void add(long nanos) {
        samples.add(nanos);
    }

    int count() {
        return samples.size();
    }

    /** The nearest-rank percentile in milliseconds, or {@link Double#NaN} without samples. */
    double percentileMillis(double percentile) {
        List<Long> sorted;
        synchronized (samples) {
            sorted = new ArrayList<>(samples);
        }
        if (sorted.isEmpty()) {
            return Double.NaN;
        }
        Collections.sort(sorted);
        int rank = (int) Math.ceil(percentile / 100 * sorted.size());
        return sorted.get(Math.max(rank, 1) - 1) / 1_000_000d;
    }

    String summaryMillis() {
        if (count() == 0) {
            return "- | - | - | -";
        }
        return String.format(Locale.ROOT, "%.0f | %.0f | %.0f | %.0f",
                percentileMillis(50), percentileMillis(95), percentileMillis(99), percentileMillis(100));
    }
}
