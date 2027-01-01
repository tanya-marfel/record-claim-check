/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** Heap occupancy read from the lines that {@code -Xlog:gc:stdout:uptime} writes into the proxy log. */
record GcLog(int collections, int fullCollections, int peakBeforeMib, int peakAfterMib, OptionalInt peakAfterFullMib,
        double pauseMillis, double uptimeSeconds) {

    private static final Pattern PAUSE = Pattern.compile(
            "^\\[([0-9]+\\.[0-9]+)s].*GC\\(\\d+\\) Pause (Young|Full|Remark|Cleanup)\\b.* (\\d+)M->(\\d+)M\\(\\d+M\\) ([0-9.]+)ms");

    static GcLog parse(Stream<String> lines) {
        var totals = new Totals();
        lines.map(PAUSE::matcher).filter(Matcher::find).forEach(totals::add);
        return totals.toGcLog();
    }

    double pauseShare() {
        return uptimeSeconds == 0 ? 0 : pauseMillis / 1000 / uptimeSeconds;
    }

    private static final class Totals {
        private int collections;
        private int fullCollections;
        private int peakBeforeMib;
        private int peakAfterMib;
        private int peakAfterFullMib = -1;
        private double pauseMillis;
        private double uptimeSeconds;

        void add(Matcher pause) {
            int before = Integer.parseInt(pause.group(3));
            int after = Integer.parseInt(pause.group(4));
            collections++;
            peakBeforeMib = Math.max(peakBeforeMib, before);
            peakAfterMib = Math.max(peakAfterMib, after);
            if (pause.group(2).equals("Full")) {
                fullCollections++;
                peakAfterFullMib = Math.max(peakAfterFullMib, after);
            }
            pauseMillis += Double.parseDouble(pause.group(5));
            uptimeSeconds = Double.parseDouble(pause.group(1));
        }

        GcLog toGcLog() {
            var afterFull = peakAfterFullMib < 0 ? OptionalInt.empty() : OptionalInt.of(peakAfterFullMib);
            return new GcLog(collections, fullCollections, peakBeforeMib, peakAfterMib, afterFull, pauseMillis, uptimeSeconds);
        }
    }
}
