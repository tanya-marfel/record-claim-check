/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

/** Many consumers, each on its own connection, that all start a full backlog behind. */
final class LaggingScenario {

    private static final int FAILED_CHECKS_BEFORE_THE_PROXY_IS_GONE = 3;
    private static final Duration CLIENTS_READY_PATIENCE = Duration.ofSeconds(120);
    private static final String HEADER = "| consumers | caught up | records restored | wrong values | MiB/s, all consumers "
            + "| seconds to catch up, slowest | ms between polls with records p50 | p95 | p99 | max | consumer errors "
            + "| gets | get s p50 | get s p99 | get s bound | " + Report.FILTER_COUNTERS_HEADER
            + " | netty pooled memory peak (MiB) | proxy stayed up |";

    private final Settings settings;
    private final KafkaLoad kafka;
    private final ProxyProbe proxy;
    private final Report report;

    LaggingScenario(Settings settings, KafkaLoad kafka, ProxyProbe proxy, Report report) {
        this.settings = settings;
        this.kafka = kafka;
        this.proxy = proxy;
        this.report = report;
    }

    private String topic() {
        return kafka.topic("lagging");
    }

    void writeBacklog() {
        var shape = settings.lagShape();
        int partitions = settings.lagPartitions();
        kafka.createTopic(topic(), partitions);
        long batches = LoadPlan.lagBacklogRecords(settings) / shape.records();
        var next = new AtomicLong();
        var payloads = new Payloads(shape.valueBytes());
        int producers = settings.lagBacklogProducers();
        try (var threads = Executors.newFixedThreadPool(producers)) {
            var writers = IntStream.range(0, producers).mapToObj(ignored -> threads.submit(() -> {
                try (var producer = kafka.producer(shape)) {
                    for (long batch = next.getAndIncrement(); batch < batches; batch = next.getAndIncrement()) {
                        KafkaLoad.sendBatch(producer, topic(), (int) (batch % partitions),
                                KafkaLoad.values(payloads, shape.records()));
                    }
                }
            })).toList();
            writers.forEach(LaggingScenario::await);
        }
        report.text("Backlog: " + batches * shape.records() + " values of " + shape.valueBytes() + " bytes in batches of "
                + shape.records() + ", over " + partitions + " partitions.");
    }

    void consume(int consumers) {
        long backlog = LoadPlan.lagBacklogRecords(settings);
        var before = proxy.metrics();
        var progress = new Progress();
        var watch = new ProxyWatch();
        var stop = new AtomicBoolean();
        var lined = new CyclicBarrier(consumers);
        long started = System.nanoTime();
        var readers = new ArrayList<Future<Double>>();
        try (var threads = Executors.newFixedThreadPool(consumers)) {
            for (int reader = 0; reader < consumers; reader++) {
                readers.add(threads.submit(() -> catchUp(backlog, progress, lined, stop)));
            }
            while (!readers.stream().allMatch(Future::isDone) && !stop.get()) {
                ProxyProbe.pause(Duration.ofSeconds(1));
                watch.check();
                if (watch.isGone() || System.nanoTime() - started > settings.lagTimeout().toNanos()) {
                    stop.set(true);
                }
            }
        }
        double seconds = (System.nanoTime() - started) / 1e9;
        var secondsToCatchUp = readers.stream().map(LaggingScenario::await).filter(value -> value >= 0).toList();
        var gained = watch.isGone() || !proxy.isLive() ? ProxyMetrics.unavailable() : proxy.metrics().since(before);
        double mib = progress.records.get() * (double) settings.lagShape().valueBytes() / 1_048_576;
        report.table("Consumers lagging at once", HEADER, "| " + String.join(" | ",
                Integer.toString(consumers),
                Integer.toString(secondsToCatchUp.size()),
                Long.toString(progress.records.get()),
                Long.toString(progress.wrongValues.get()),
                String.format(Locale.ROOT, "%.1f", mib / seconds),
                secondsToCatchUp.stream().mapToDouble(Double::doubleValue).max().stream()
                        .mapToObj(value -> String.format(Locale.ROOT, "%.1f", value)).findFirst().orElse("-"),
                progress.gaps.summaryMillis(),
                Integer.toString(progress.errors.get()),
                Report.storeCallSeconds(gained, "get"),
                Report.filterCounters(gained),
                String.format(Locale.ROOT, "%.0f", watch.nettyPeakBytes / 1_048_576),
                watch.isGone() ? "no: counters lost" : "yes") + " |");
    }

    /** Returns the seconds this consumer needed to read the backlog, or -1 if it did not finish. */
    private double catchUp(long backlog, Progress progress, CyclicBarrier lined, AtomicBoolean stop) throws Exception {
        try (var consumer = kafka.consumer(Map.of())) {
            var partitions = KafkaLoad.partitions(topic(), settings.lagPartitions());
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            lined.await(CLIENTS_READY_PATIENCE.toSeconds(), TimeUnit.SECONDS);
            long started = System.nanoTime();
            long lastRecords = started;
            long read = 0;
            while (read < backlog && !stop.get()) {
                try {
                    var records = consumer.poll(Duration.ofMillis(500));
                    if (records.isEmpty()) {
                        continue;
                    }
                    progress.gaps.add(System.nanoTime() - lastRecords);
                    for (var record : records) {
                        progress.records.incrementAndGet();
                        if (!KafkaLoad.isRestoredUnchanged(record)) {
                            progress.wrongValues.incrementAndGet();
                        }
                    }
                    read += records.count();
                    lastRecords = System.nanoTime();
                } catch (org.apache.kafka.common.KafkaException e) {
                    progress.errors.incrementAndGet();
                    System.err.println("consumer error: " + e.getClass().getSimpleName());
                    ProxyProbe.pause(Duration.ofSeconds(1));
                }
            }
            return read >= backlog ? (System.nanoTime() - started) / 1e9 : -1;
        }
    }

    /** A proxy under memory pressure can miss a check, so only several misses in a row mean it is gone. */
    private final class ProxyWatch {
        private int failedChecksInARow;
        private double nettyPeakBytes;

        void check() {
            if (!proxy.isLive()) {
                failedChecksInARow++;
                return;
            }
            failedChecksInARow = 0;
            try {
                nettyPeakBytes = Math.max(nettyPeakBytes, proxy.metrics().sum("netty_allocator_memory_used", Map.of()));
            } catch (UncheckedIOException e) {
                System.err.println("a memory sample was missed");
            }
        }

        boolean isGone() {
            return failedChecksInARow >= FAILED_CHECKS_BEFORE_THE_PROXY_IS_GONE;
        }
    }

    private static <T> T await(Future<T> task) {
        try {
            return task.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException("a client of the load test failed", e.getCause());
        }
    }

    private static final class Progress {
        private final AtomicLong records = new AtomicLong();
        private final AtomicLong wrongValues = new AtomicLong();
        private final AtomicInteger errors = new AtomicInteger();
        private final Latencies gaps = new Latencies();
    }
}
