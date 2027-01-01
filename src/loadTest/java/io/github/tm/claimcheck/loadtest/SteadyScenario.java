/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.common.header.internals.RecordHeader;

/** Producers at a fixed rate with consumers that keep up: end-to-end latency, and failures under load. */
final class SteadyScenario {

    private static final String BATCH_HEADER = "batch";
    private static final Duration READERS_PATIENCE = Duration.ofSeconds(60);
    private static final Duration DRAIN_PATIENCE = Duration.ofSeconds(60);
    private static final String HEADER = "| batch shape | batches/s asked | batches/s acknowledged | MiB/s acknowledged "
            + "| batches ok | batches failed | producer retries | produce ms p50 | p95 | p99 | max "
            + "| batches consumed, all consumers | end-to-end ms p50 | p95 | p99 | max | wrong values "
            + "| puts | put s p50 | put s p99 | put s bound | gets | get s p50 | get s p99 | get s bound | "
            + Report.FILTER_COUNTERS_HEADER + " |";

    private final Settings settings;
    private final KafkaLoad kafka;
    private final ProxyProbe proxy;
    private final Report report;
    private final Duration readersPatience;

    private final Map<Long, Long> sentAt = new ConcurrentHashMap<>();
    private final AtomicLong batchIds = new AtomicLong();
    private final AtomicInteger acknowledged = new AtomicInteger();
    private final AtomicInteger failed = new AtomicInteger();
    private final AtomicInteger wrongValues = new AtomicInteger();
    private final AtomicLong retries = new AtomicLong();
    private final Latencies produceLatencies = new Latencies();
    private final Latencies endToEndLatencies = new Latencies();
    private final AtomicBoolean producersDone = new AtomicBoolean();

    SteadyScenario(Settings settings, KafkaLoad kafka, ProxyProbe proxy, Report report) {
        this(settings, kafka, proxy, report, READERS_PATIENCE);
    }

    SteadyScenario(Settings settings, KafkaLoad kafka, ProxyProbe proxy, Report report, Duration readersPatience) {
        this.readersPatience = readersPatience;
        this.settings = settings;
        this.kafka = kafka;
        this.proxy = proxy;
        this.report = report;
    }

    void run() throws InterruptedException {
        var topic = kafka.topic("steady");
        kafka.createTopic(topic, settings.steadyPartitions());
        var before = proxy.metrics();
        double seconds;
        try (var consumers = Executors.newFixedThreadPool(settings.steadyConsumers())) {
            var assigned = new CountDownLatch(settings.steadyConsumers());
            var readers = start(consumers, settings.steadyConsumers(), () -> tail(topic, assigned));
            try {
                requireReady(readers, assigned);
                long started = System.nanoTime();
                produceFromEveryProducer(topic, started);
                seconds = (System.nanoTime() - started) / 1e9;
            } finally {
                producersDone.set(true);
            }
            readers.forEach(SteadyScenario::await);
        }
        var gained = proxy.metrics().since(before);
        double mib = acknowledged.get() * (double) settings.steadyShape().bytes() / 1_048_576;
        report.table("Steady load", HEADER, "| " + String.join(" | ",
                settings.steadyShape().toString(),
                Integer.toString(settings.steadyBatchesPerSecond()),
                String.format(Locale.ROOT, "%.2f", acknowledged.get() / seconds),
                String.format(Locale.ROOT, "%.1f", mib / seconds),
                Integer.toString(acknowledged.get()),
                Integer.toString(failed.get()),
                Long.toString(retries.get()),
                produceLatencies.summaryMillis(),
                Integer.toString(endToEndLatencies.count()),
                endToEndLatencies.summaryMillis(),
                Integer.toString(wrongValues.get()),
                Report.storeCallSeconds(gained, "put"),
                Report.storeCallSeconds(gained, "get"),
                Report.filterCounters(gained)) + " |");
    }

    private void requireReady(List<Future<?>> readers, CountDownLatch assigned) throws InterruptedException {
        if (!assigned.await(readersPatience.toMillis(), TimeUnit.MILLISECONDS)) {
            readers.stream().filter(Future::isDone).forEach(SteadyScenario::await);
            throw new IllegalStateException("the consumers were not ready within " + readersPatience
                    + ", so nothing was produced");
        }
    }

    private void produceFromEveryProducer(String topic, long started) {
        try (var producers = Executors.newFixedThreadPool(settings.steadyProducers())) {
            start(producers, settings.steadyProducers(), () -> produce(topic, started)).forEach(SteadyScenario::await);
        }
    }

    private void produce(String topic, long started) {
        var shape = settings.steadyShape();
        var payloads = new Payloads(shape.valueBytes());
        long interval = TimeUnit.SECONDS.toNanos(1) * settings.steadyProducers() / settings.steadyBatchesPerSecond();
        long next = System.nanoTime();
        try (var producer = kafka.producer(shape)) {
            while (System.nanoTime() - started < settings.steadyDuration().toNanos()) {
                long id = batchIds.incrementAndGet();
                var values = KafkaLoad.values(payloads, shape.records());
                sentAt.put(id, System.nanoTime());
                try {
                    produceLatencies.add(KafkaLoad.sendBatch(producer, topic, (int) (id % settings.steadyPartitions()),
                            values, new RecordHeader(BATCH_HEADER, ByteBuffer.allocate(Long.BYTES).putLong(id).array())));
                    acknowledged.incrementAndGet();
                } catch (KafkaLoad.BatchFailedException e) {
                    failed.incrementAndGet();
                    System.err.println("batch failed: " + e.getMessage());
                }
                next += interval;
                long wait = next - System.nanoTime();
                if (wait > 0) {
                    ProxyProbe.pause(Duration.ofNanos(wait));
                }
            }
            producer.metrics().entrySet().stream()
                    .filter(metric -> metric.getKey().name().equals("record-retry-total"))
                    .forEach(metric -> retries.addAndGet(((Number) metric.getValue().metricValue()).longValue()));
        }
    }

    private void tail(String topic, CountDownLatch assigned) {
        var recordsOfBatch = new HashMap<Long, Integer>();
        int consumed = 0;
        long lastRecords = System.nanoTime();
        try (var consumer = kafka.consumer(Map.of())) {
            var partitions = KafkaLoad.partitions(topic, settings.steadyPartitions());
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            partitions.forEach(consumer::position);
            assigned.countDown();
            while (!producersDone.get() || consumed < acknowledged.get()
                    && System.nanoTime() - lastRecords < DRAIN_PATIENCE.toNanos()) {
                var records = consumer.poll(Duration.ofMillis(200));
                long received = System.nanoTime();
                for (var record : records) {
                    lastRecords = received;
                    wrongValues.addAndGet(KafkaLoad.isRestoredUnchanged(record) ? 0 : 1);
                    long id = ByteBuffer.wrap(record.headers().lastHeader(BATCH_HEADER).value()).getLong();
                    if (recordsOfBatch.merge(id, 1, Integer::sum) == settings.steadyShape().records()) {
                        endToEndLatencies.add(received - sentAt.get(id));
                        consumed++;
                    }
                }
            }
        }
    }

    private static List<Future<?>> start(ExecutorService threads, int count, Runnable client) {
        var started = new ArrayList<Future<?>>();
        for (int index = 0; index < count; index++) {
            started.add(threads.submit(client));
        }
        return started;
    }

    private static void await(Future<?> task) {
        try {
            task.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new IllegalStateException("a client of the load test failed", e.getCause());
        }
    }
}
