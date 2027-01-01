/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One run of the cold-start measurement: a large produce, then a second one, while small records that
 * never reach the store show how long other connections waited. Run it right after a proxy restart.
 */
final class FirstUseScenario {

    private static final int SMALL_BYTES = 100;
    private static final Duration SMALL_INTERVAL = Duration.ofMillis(20);
    private static final Duration WINDOW = Duration.ofMillis(500);
    private static final String HEADER = "| run | cold large produce ms | warm large produce ms | first use ms "
            + "| small records ms, median outside | small records ms, max during cold |";

    private final Settings settings;
    private final KafkaLoad kafka;
    private final Report report;

    FirstUseScenario(Settings settings, KafkaLoad kafka, Report report) {
        this.settings = settings;
        this.kafka = kafka;
        this.report = report;
    }

    void run(int run) throws InterruptedException {
        var topic = kafka.topic("first-use");
        kafka.createTopic(topic, 1);
        var samples = new ArrayList<Sample>();
        var stop = new AtomicBoolean();
        var smallRecords = Thread.ofPlatform().start(() -> produceSmallRecords(topic, samples, stop));
        ProxyProbe.pause(Duration.ofSeconds(10));
        long coldStarted = System.nanoTime();
        long cold = produceLarge(topic);
        long coldEnded = System.nanoTime();
        long warm = produceLarge(topic);
        ProxyProbe.pause(Duration.ofSeconds(3));
        stop.set(true);
        smallRecords.join();
        report.table("First use after a restart", HEADER, row(run, cold, warm, samples, coldStarted, coldEnded));
    }

    private long produceLarge(String topic) {
        var shape = new BatchShape(1, settings.firstUseValueBytes());
        var payloads = new Payloads(shape.valueBytes());
        try (var producer = kafka.producer(shape)) {
            return KafkaLoad.sendBatch(producer, topic, 0, KafkaLoad.values(payloads, 1));
        }
    }

    private void produceSmallRecords(String topic, List<Sample> samples, AtomicBoolean stop) {
        var payloads = new Payloads(SMALL_BYTES);
        try (var producer = kafka.producer(new BatchShape(1, SMALL_BYTES), 0)) {
            while (!stop.get()) {
                long sent = System.nanoTime();
                producer.send(KafkaLoad.record(topic, 0, payloads.next(), new org.apache.kafka.common.header.Header[0]),
                        (metadata, failure) -> {
                            if (failure == null) {
                                synchronized (samples) {
                                    samples.add(new Sample(sent, System.nanoTime() - sent));
                                }
                            }
                        });
                ProxyProbe.pause(SMALL_INTERVAL);
            }
        }
    }

    private static String row(int run, long cold, long warm, List<Sample> samples, long coldStarted, long coldEnded) {
        var outside = new Latencies();
        long during = 0;
        synchronized (samples) {
            for (var sample : samples) {
                boolean overlaps = sample.sent() + sample.latency() >= coldStarted - WINDOW.toNanos()
                        && sample.sent() <= coldEnded + WINDOW.toNanos();
                if (overlaps) {
                    during = Math.max(during, sample.latency());
                } else {
                    outside.add(sample.latency());
                }
            }
        }
        return String.format(Locale.ROOT, "| %d | %.0f | %.0f | %.0f | %.0f | %.0f |",
                run, cold / 1e6, warm / 1e6, (cold - warm) / 1e6, outside.percentileMillis(50), during / 1e6);
    }

    private record Sample(long sent, long latency) {
    }
}
