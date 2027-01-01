/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/** The knobs of a load test, read from the environment that the env file fills. */
final class Settings {

    private final Map<String, String> environment;

    Settings(Map<String, String> environment) {
        this.environment = Map.copyOf(environment);
    }

    String proxyBootstrap() {
        return text("PROXY_BOOTSTRAP", "proxy:9192");
    }

    String brokerBootstrap() {
        return text("BROKER_BOOTSTRAP", "kafka:9092");
    }

    URI proxyManagement() {
        return URI.create(text("PROXY_MANAGEMENT", "http://proxy:9190"));
    }

    Path resultsDirectory() {
        return Path.of(text("RESULTS_DIR", "/results"));
    }

    String runId() {
        return text("RUN_ID", "manual");
    }

    int thresholdBytes() {
        return positive("THRESHOLD_BYTES", 1_048_576);
    }

    String batchShapes() {
        return text("BATCH_SHAPES", "1x1048577 8x1048577 32x2097152 4x16777216 48x2097152");
    }

    int batchSamples() {
        return positive("BATCH_SAMPLES", 20);
    }

    String lagConsumers() {
        return text("LAG_CONSUMERS", "1 5 10 25 50");
    }

    int lagPartitions() {
        return positive("LAG_PARTITIONS", 12);
    }

    BatchShape lagShape() {
        return BatchShape.parse(text("LAG_SHAPE", "4x2097152"));
    }

    int lagBacklogMib() {
        return positive("LAG_BACKLOG_MIB", 1024);
    }

    int lagBacklogProducers() {
        return positive("LAG_BACKLOG_PRODUCERS", 2);
    }

    Duration lagTimeout() {
        return Duration.ofSeconds(positive("LAG_TIMEOUT_SECONDS", 600));
    }

    BatchShape steadyShape() {
        return BatchShape.parse(text("STEADY_SHAPE", "4x2097152"));
    }

    int steadyProducers() {
        return positive("STEADY_PRODUCERS", 4);
    }

    int steadyConsumers() {
        return positive("STEADY_CONSUMERS", 2);
    }

    int steadyPartitions() {
        return positive("STEADY_PARTITIONS", 12);
    }

    int steadyBatchesPerSecond() {
        return positive("STEADY_BATCHES_PER_SECOND", 2);
    }

    Duration steadyDuration() {
        return Duration.ofSeconds(positive("STEADY_SECONDS", 600));
    }

    int firstUseRuns() {
        return positive("FIRST_USE_RUNS", 5);
    }

    int firstUseValueBytes() {
        return positive("FIRST_USE_VALUE_BYTES", 2_097_152);
    }

    BatchShape shutdownShape() {
        return BatchShape.parse(text("SHUTDOWN_SHAPE", "1x2097152"));
    }

    int shutdownBatchesPerSecond() {
        return positive("SHUTDOWN_BATCHES_PER_SECOND", 10);
    }

    Duration shutdownDuration() {
        return Duration.ofSeconds(positive("SHUTDOWN_SECONDS", 60));
    }

    private String text(String name, String fallback) {
        var value = environment.get(name);
        return value == null || value.isBlank() ? fallback : value.strip();
    }

    private int positive(String name, int fallback) {
        var value = text(name, Integer.toString(fallback));
        if (!value.matches("[1-9][0-9]{0,8}")) {
            throw new IllegalArgumentException(name + " must be a positive whole number, not '" + value + "'");
        }
        return Integer.parseInt(value);
    }
}
