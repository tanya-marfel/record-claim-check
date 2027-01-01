/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;

/**
 * Produces and fetches one batch at a time, for each batch shape, so that the latency of a batch is
 * that of its store calls and not of a queue in front of them.
 */
final class BatchLatencyScenario {

    private static final int FAILURES_IN_A_ROW_BEFORE_GIVING_UP = 3;
    private static final Duration LONGEST_WAIT_FOR_A_BATCH = Duration.ofSeconds(90);
    private static final String HEADER = "| batch shape | batches ok | batches failed | produce ms p50 | p95 | p99 | max "
            + "| batches fetched | fetch ms p50 | p95 | p99 | max | wrong values | puts | put s p50 | put s p99 "
            + "| put s bound | gets | get s p50 | get s p99 | get s bound | " + Report.FILTER_COUNTERS_HEADER + " |";

    private final Settings settings;
    private final KafkaLoad kafka;
    private final ProxyProbe proxy;
    private final Report report;

    BatchLatencyScenario(Settings settings, KafkaLoad kafka, ProxyProbe proxy, Report report) {
        this.settings = settings;
        this.kafka = kafka;
        this.proxy = proxy;
        this.report = report;
    }

    void run() {
        BatchShape.parseList(settings.batchShapes()).forEach(this::measure);
    }

    private void measure(BatchShape shape) {
        var topic = kafka.topic("batch." + shape);
        kafka.createTopic(topic, 1);
        var before = proxy.metrics();
        var produced = produce(shape, topic);
        var fetched = fetch(shape, topic, produced.latencies().count());
        var gained = proxy.metrics().since(before);
        report.table("Latency per batch", HEADER, "| " + String.join(" | ",
                shape.toString(),
                Integer.toString(produced.latencies().count()),
                Integer.toString(produced.failed()),
                produced.latencies().summaryMillis(),
                Integer.toString(fetched.latencies().count()),
                fetched.latencies().summaryMillis(),
                Integer.toString(fetched.wrongValues()),
                Report.storeCallSeconds(gained, "put"),
                Report.storeCallSeconds(gained, "get"),
                Report.filterCounters(gained)) + " |");
        requireOffload(shape, gained);
    }

    private Produced produce(BatchShape shape, String topic) {
        var latencies = new Latencies();
        var payloads = new Payloads(shape.valueBytes());
        int failed = 0;
        int failedInARow = 0;
        try (var producer = kafka.producer(shape)) {
            for (int sample = 0; sample < settings.batchSamples() && failedInARow < FAILURES_IN_A_ROW_BEFORE_GIVING_UP; sample++) {
                try {
                    latencies.add(KafkaLoad.sendBatch(producer, topic, 0, KafkaLoad.values(payloads, shape.records())));
                    failedInARow = 0;
                } catch (KafkaLoad.BatchFailedException e) {
                    System.err.println("batch of shape " + shape + " failed: " + e.getMessage());
                    failed++;
                    failedInARow++;
                }
            }
        }
        return new Produced(latencies, failed);
    }

    /** The broker answers a fetch of one byte with a single batch, so each poll restores exactly one. */
    private Fetched fetch(BatchShape shape, String topic, int batches) {
        var latencies = new Latencies();
        int wrongValues = 0;
        var oneBatchPerFetch = Map.<String, Object>of(
                ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 1,
                ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1,
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, shape.records());
        try (var consumer = kafka.consumer(oneBatchPerFetch)) {
            var partitions = KafkaLoad.partitions(topic, 1);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long lastBatch = System.nanoTime();
            long remaining = (long) batches * shape.records();
            while (remaining > 0 && System.nanoTime() - lastBatch < LONGEST_WAIT_FOR_A_BATCH.toNanos()) {
                var records = consumer.poll(Duration.ofMillis(200));
                if (records.isEmpty()) {
                    continue;
                }
                latencies.add(System.nanoTime() - lastBatch);
                for (var record : records) {
                    wrongValues += KafkaLoad.isRestoredUnchanged(record) ? 0 : 1;
                }
                remaining -= records.count();
                lastBatch = System.nanoTime();
            }
        }
        return new Fetched(latencies, wrongValues);
    }

    private void requireOffload(BatchShape shape, ProxyMetrics gained) {
        if (shape.valueBytes() > settings.thresholdBytes()
                && gained.sum(Report.STORE_CALLS + "_count", Map.of("operation", "put")) == 0) {
            throw new IllegalStateException("values of " + shape.valueBytes() + " bytes were not offloaded: check "
                    + "the proxy log for a rejected storage mapping, and THRESHOLD_BYTES");
        }
    }

    private record Produced(Latencies latencies, int failed) {
    }

    private record Fetched(Latencies latencies, int wrongValues) {
    }
}
