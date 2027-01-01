/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * The least the configured scenarios ask of the store: one upload for each offloaded value and one
 * download for each value and consumer. Retries, cuts that fetch a value again, and repeated steps
 * add to it.
 */
final class LoadPlan {

    private static final double GIB = 1024d * 1024 * 1024;

    private final Settings settings;

    LoadPlan(Settings settings) {
        this.settings = settings;
    }

    List<Step> steps() {
        var steps = new ArrayList<Step>();
        steps.add(batchLatency());
        steps.add(lagging());
        steps.add(steady());
        steps.add(firstUse());
        steps.add(shutdown());
        return steps;
    }

    private Step batchLatency() {
        var shapes = BatchShape.parseList(settings.batchShapes());
        long values = shapes.stream().mapToLong(shape -> (long) settings.batchSamples() * shape.records()).sum();
        long bytes = shapes.stream().mapToLong(shape -> settings.batchSamples() * shape.bytes()).sum();
        return new Step("batch", values, values, bytes, bytes);
    }

    private Step lagging() {
        var shape = settings.lagShape();
        long values = lagBacklogRecords(settings);
        long readers = Arrays.stream(settings.lagConsumers().split("[ ,]+")).mapToLong(Long::parseLong).sum();
        long bytes = values * shape.valueBytes();
        return new Step("lagging", values, values * readers, bytes, bytes * readers);
    }

    private Step steady() {
        var shape = settings.steadyShape();
        long values = settings.steadyDuration().toSeconds() * settings.steadyBatchesPerSecond() * shape.records();
        long bytes = values * shape.valueBytes();
        return new Step("steady", values, values * settings.steadyConsumers(), bytes, bytes * settings.steadyConsumers());
    }

    private Step firstUse() {
        long values = 2L * settings.firstUseRuns();
        return new Step("first use", values, 0, values * settings.firstUseValueBytes(), 0);
    }

    private Step shutdown() {
        var shape = settings.shutdownShape();
        long values = settings.shutdownDuration().toSeconds() * settings.shutdownBatchesPerSecond() * shape.records();
        long bytes = values * shape.valueBytes();
        return new Step("shutdown", values, values, bytes, bytes);
    }

    /** Whole batches, the same number for each partition, holding at least the backlog that was asked for. */
    static long lagBacklogRecords(Settings settings) {
        var shape = settings.lagShape();
        long wanted = settings.lagBacklogMib() * 1024L * 1024;
        long perRound = settings.lagPartitions() * shape.bytes();
        return Math.ceilDiv(wanted, perRound) * settings.lagPartitions() * shape.records();
    }

    String toMarkdown() {
        var table = new StringBuilder("| Step | PUT requests | GET requests | Uploaded and stored (GiB) | Downloaded (GiB) |\n"
                + "| --- | --- | --- | --- | --- |\n");
        var total = new Step("total", 0, 0, 0, 0);
        for (var step : steps()) {
            table.append(step.row());
            total = total.plus(step);
        }
        return table.append(total.row()).toString();
    }

    record Step(String name, long puts, long gets, long uploadedBytes, long downloadedBytes) {

        Step plus(Step other) {
            return new Step(name, puts + other.puts, gets + other.gets, uploadedBytes + other.uploadedBytes,
                    downloadedBytes + other.downloadedBytes);
        }

        String row() {
            return String.format(Locale.ROOT, "| %s | %d | %d | %.2f | %.2f |%n",
                    name, puts, gets, uploadedBytes / GIB, downloadedBytes / GIB);
        }
    }
}
