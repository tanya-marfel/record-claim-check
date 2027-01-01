/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Large records at a steady rate while the script stops and starts the proxy, then a read of
 * everything, to show what clients see and that no acknowledged record was lost or altered.
 */
final class ShutdownScenario {

    private static final Duration READ_BACK_PATIENCE = Duration.ofSeconds(60);
    private static final String HEADER = "| records sent | acknowledged | given up by the producer | producer retries "
            + "| produce ms p50 | p95 | p99 | max | acknowledged records read back | wrong values | producer errors |";

    private final Settings settings;
    private final KafkaLoad kafka;
    private final Report report;

    ShutdownScenario(Settings settings, KafkaLoad kafka, Report report) {
        this.settings = settings;
        this.kafka = kafka;
        this.report = report;
    }

    void run() {
        var topic = kafka.topic("shutdown");
        kafka.createTopic(topic, 1);
        var shape = settings.shutdownShape();
        var payloads = new Payloads(shape.valueBytes());
        var latencies = new Latencies();
        var acknowledgedOffsets = ConcurrentHashMap.<Long>newKeySet();
        var errors = new ConcurrentHashMap<String, AtomicInteger>();
        var sent = new AtomicInteger();
        long retries;
        long interval = 1_000_000_000L / settings.shutdownBatchesPerSecond();
        long started = System.nanoTime();
        try (var producer = kafka.producer(shape, 5)) {
            for (long next = started; System.nanoTime() - started < settings.shutdownDuration().toNanos(); next += interval) {
                for (var value : KafkaLoad.values(payloads, shape.records())) {
                    long sentAt = System.nanoTime();
                    sent.incrementAndGet();
                    producer.send(KafkaLoad.record(topic, 0, value, new org.apache.kafka.common.header.Header[0]),
                            (metadata, failure) -> {
                                if (failure == null) {
                                    latencies.add(System.nanoTime() - sentAt);
                                    acknowledgedOffsets.add(metadata.offset());
                                } else {
                                    errors.computeIfAbsent(failure.getClass().getSimpleName(), ignored -> new AtomicInteger())
                                            .incrementAndGet();
                                }
                            });
                }
                long wait = next + interval - System.nanoTime();
                if (wait > 0) {
                    ProxyProbe.pause(Duration.ofNanos(wait));
                }
            }
            producer.flush();
            retries = producer.metrics().entrySet().stream()
                    .filter(metric -> metric.getKey().name().equals("record-retry-total"))
                    .mapToLong(metric -> ((Number) metric.getValue().metricValue()).longValue())
                    .sum();
        }
        var readBack = readBack(topic, acknowledgedOffsets);
        int givenUp = errors.values().stream().mapToInt(AtomicInteger::get).sum();
        report.table("Clients across a proxy restart", HEADER, "| " + String.join(" | ",
                Integer.toString(sent.get()),
                Integer.toString(acknowledgedOffsets.size()),
                Integer.toString(givenUp),
                Long.toString(retries),
                latencies.summaryMillis(),
                Integer.toString(readBack.found()),
                Integer.toString(readBack.wrongValues()),
                errors.isEmpty() ? "none" : new TreeMap<>(errors).toString()) + " |");
    }

    private ReadBack readBack(String topic, Set<Long> acknowledgedOffsets) {
        var found = new HashSet<Long>();
        int wrongValues = 0;
        try (var consumer = kafka.consumer(Map.of())) {
            var partitions = KafkaLoad.partitions(topic, 1);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long lastRecords = System.nanoTime();
            while (found.size() < acknowledgedOffsets.size()
                    && System.nanoTime() - lastRecords < READ_BACK_PATIENCE.toNanos()) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    lastRecords = System.nanoTime();
                    if (acknowledgedOffsets.contains(record.offset())) {
                        found.add(record.offset());
                    }
                    wrongValues += KafkaLoad.isRestoredUnchanged(record) ? 0 : 1;
                }
            }
        }
        return new ReadBack(found.size(), wrongValues);
    }

    private record ReadBack(int found, int wrongValues) {
    }
}
