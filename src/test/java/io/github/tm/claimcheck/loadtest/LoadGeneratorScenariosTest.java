/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils;
import io.kroxylicious.testing.integration.tester.KroxyliciousTester;
import io.kroxylicious.testing.integration.tester.KroxyliciousTesters;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.common.KafkaClusterConfig;
import io.kroxylicious.testing.kafka.common.KafkaClusterFactory;

import io.github.tm.claimcheck.ClaimCheckConfig;
import io.github.tm.claimcheck.mapping.FileMappingSourceConfig;
import io.github.tm.claimcheck.mapping.TopicOwnership;
import io.github.tm.claimcheck.store.InMemoryObjectStore;
import io.github.tm.claimcheck.store.InMemoryObjectStoreConfig;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs every scenario of the load generator against an in-VM broker and proxy with a store in memory. */
class LoadGeneratorScenariosTest {

    private static final int THRESHOLD_BYTES = 1024;

    @TempDir
    static Path directory;

    private static KafkaCluster cluster;
    private static KroxyliciousTester proxyTester;
    private static String storeId;
    private static int managementPort;

    @BeforeAll
    static void startTheClusterAndTheProxy() throws Exception {
        storeId = "load-test-" + UUID.randomUUID();
        InMemoryObjectStore.register(storeId);
        cluster = KafkaClusterFactory.create(KafkaClusterConfig.builder().build());
        cluster.start();
        managementPort = freeLoopbackPort();
        proxyTester = KroxyliciousTesters.kroxyliciousTester(KroxyliciousConfigUtils.proxy(cluster)
                .addToFilterDefinitions(new NamedFilterDefinition("claim-check", "ClaimCheck", filterConfig()))
                .addToDefaultFilters("claim-check")
                .withNewManagement()
                .withBindAddress("127.0.0.1")
                .withPort(managementPort)
                .withNewEndpoints()
                .withNewPrometheus()
                .endPrometheus()
                .endEndpoints()
                .endManagement());
    }

    @AfterAll
    static void stopTheClusterAndTheProxy() throws Exception {
        if (proxyTester != null) {
            proxyTester.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        InMemoryObjectStore.unregister(storeId);
    }

    @Test
    void theBatchStepTimesEveryBatchAndItsStoreCalls() throws Exception {
        var run = runWith(Map.of("BATCH_SHAPES", "1x4096 3x4096", "BATCH_SAMPLES", "2"));

        new BatchLatencyScenario(run.settings, run.kafka, run.proxy, run.report).run();

        var row = run.row("Latency per batch", "3x4096");
        assertCells(row, Map.of("batches ok", "2", "batches failed", "0", "batches fetched", "2", "wrong values", "0",
                "puts", "6", "gets", "6", "failed store calls", "0"));
    }

    @Test
    void theBatchStepStopsWhenTheValuesWereNotOffloaded() throws Exception {
        var run = runWith(Map.of("BATCH_SHAPES", "1x512", "BATCH_SAMPLES", "1", "THRESHOLD_BYTES", "100"));

        var failure = assertThrows(IllegalStateException.class,
                () -> new BatchLatencyScenario(run.settings, run.kafka, run.proxy, run.report).run());

        assertTrue(failure.getMessage().contains("were not offloaded"), failure.getMessage());
    }

    @Test
    void theLaggingStepReadsTheWholeBacklogWithEveryConsumer() throws Exception {
        var run = runWith(Map.of("LAG_PARTITIONS", "2", "LAG_SHAPE", "4x4096", "LAG_BACKLOG_MIB", "1"));
        var lagging = new LaggingScenario(run.settings, run.kafka, run.proxy, run.report);

        lagging.writeBacklog();
        lagging.consume(2);

        var row = run.row("Consumers lagging at once", "2");
        assertCells(row, Map.of("caught up", "2", "records restored", "512", "wrong values", "0",
                "consumer errors", "0", "proxy stayed up", "yes"));
        assertNotEquals("0", row.get("cut: fetch limit"));
    }

    @Test
    void theSteadyStepMeasuresEndToEndLatency() throws Exception {
        var run = runWith(Map.of("STEADY_SHAPE", "2x4096", "STEADY_SECONDS", "3", "STEADY_PRODUCERS", "2",
                "STEADY_CONSUMERS", "2", "STEADY_PARTITIONS", "2", "STEADY_BATCHES_PER_SECOND", "4"));

        new SteadyScenario(run.settings, run.kafka, run.proxy, run.report).run();

        var row = run.row("Steady load", "2x4096");
        assertCells(row, Map.of("batches failed", "0", "wrong values", "0", "produce requests failed", "0"));
        assertEquals(2 * Integer.parseInt(row.get("batches ok")),
                Integer.parseInt(row.get("batches consumed, all consumers")));
    }

    @Test
    void theFirstUseStepComparesAColdWithAWarmProduce() throws Exception {
        var run = runWith(Map.of("FIRST_USE_VALUE_BYTES", "4096"));

        new FirstUseScenario(run.settings, run.kafka, run.report).run(1);

        var row = run.row("First use after a restart", "1");
        assertTrue(Integer.parseInt(row.get("cold large produce ms")) >= 0, row.toString());
        assertTrue(Integer.parseInt(row.get("small records ms, median outside")) >= 0, row.toString());
    }

    @Test
    void theSteadyStepDoesNotProduceBeforeItsReadersAreReady() throws Exception {
        var run = runWith(Map.of("STEADY_SECONDS", "2", "STEADY_SHAPE", "1x4096", "STEADY_PARTITIONS", "2"));
        var steady = new SteadyScenario(run.settings, run.kafka, run.proxy, run.report, Duration.ZERO);

        var failure = assertThrows(IllegalStateException.class, steady::run);

        assertTrue(failure.getMessage().contains("not ready"), failure.getMessage());
        assertEquals(List.of(), valuesOnTheBroker(run.kafka.topic("steady"), 2));
    }

    @Test
    void theSteadyStepEndsWhenAProducerFails() throws Exception {
        var run = runWith(Map.of("STEADY_SECONDS", "not-a-number", "STEADY_SHAPE", "1x4096", "STEADY_PARTITIONS", "2"));
        var steady = new SteadyScenario(run.settings, run.kafka, run.proxy, run.report);

        var failure = assertTimeoutPreemptively(Duration.ofSeconds(60),
                () -> assertThrows(IllegalStateException.class, steady::run));

        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    }

    @Test
    void aFirstUseStepThatFailsStopsItsSmallRecords() throws Exception {
        var run = runWith(Map.of("FIRST_USE_VALUE_BYTES", "100000"));
        var firstUse = new FirstUseScenario(run.settings, run.kafka, run.report);

        assertThrows(KafkaLoad.BatchFailedException.class, () -> firstUse.run(1));

        assertFalse(isRunning(FirstUseScenario.SMALL_RECORDS_THREAD), "the small records are still being produced");
    }

    @Test
    void theSmallRecordsOfTheFirstUseStepAreNotAboveTheThreshold() throws Exception {
        var run = runWith(Map.of("FIRST_USE_VALUE_BYTES", "4096", "THRESHOLD_BYTES", "10"));

        new FirstUseScenario(run.settings, run.kafka, run.report).run(1);

        var inline = inlineValuesOnTheBroker(run.kafka.topic("first-use"), 1);
        assertFalse(inline.isEmpty(), "no small record reached the broker");
        assertEquals(10, inline.stream().mapToInt(value -> value.length).max().orElseThrow());
    }

    @Test
    void theShutdownStepReadsBackEveryAcknowledgedRecord() throws Exception {
        var run = runWith(Map.of("SHUTDOWN_SHAPE", "1x4096", "SHUTDOWN_SECONDS", "2"));

        new ShutdownScenario(run.settings, run.kafka, run.report).run();

        var row = run.row("Clients across a proxy restart", null);
        assertEquals(row.get("acknowledged"), row.get("acknowledged records read back"));
        assertCells(row, Map.of("given up by the producer", "0", "wrong values", "0", "producer errors", "none"));
    }

    private static List<ConsumerRecord<byte[], byte[]>> recordsOnTheBroker(String topic, int partitionCount) {
        var broker = new KafkaLoad(new Settings(Map.of("PROXY_BOOTSTRAP", cluster.getBootstrapServers())));
        try (var consumer = broker.consumer(Map.of())) {
            var partitions = KafkaLoad.partitions(topic, partitionCount);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            var records = new ArrayList<ConsumerRecord<byte[], byte[]>>();
            while (partitions.stream().anyMatch(partition -> consumer.position(partition) < end.get(partition))) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            return records;
        }
    }

    private static List<byte[]> valuesOnTheBroker(String topic, int partitionCount) {
        return recordsOnTheBroker(topic, partitionCount).stream().map(ConsumerRecord::value).toList();
    }

    private static List<byte[]> inlineValuesOnTheBroker(String topic, int partitionCount) {
        return recordsOnTheBroker(topic, partitionCount).stream()
                .filter(KafkaLoad::isRestoredUnchanged)
                .map(ConsumerRecord::value)
                .toList();
    }

    private static boolean isRunning(String threadName) {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(thread -> thread.getName().equals(threadName) && thread.isAlive());
    }

    private static ClaimCheckConfig filterConfig() throws IOException {
        var mappings = Files.writeString(directory.resolve("mappings.yaml"), """
                - apiVersion: claimcheck.example.com/v1alpha1
                  kind: StorageMapping
                  metadata:
                    name: loadtest
                    namespace: loadtest
                  spec:
                    topics: ["loadtest.*"]
                    bucketName: example-claim-checks-loadtest
                    region: eu-west-1
                    roleArn: arn:aws:iam::111122223333:role/claim-check/loadtest
                    thresholdBytes: 1024
                """, UTF_8);
        return new ClaimCheckConfig("FileMappingSource", new FileMappingSourceConfig(mappings.toString()),
                "InMemoryObjectStore", new InMemoryObjectStoreConfig(storeId),
                List.of(new TopicOwnership("loadtest", List.of("loadtest.*"))),
                (long) THRESHOLD_BYTES, 65_536L, null, 8);
    }

    private static Run runWith(Map<String, String> knobs) throws IOException {
        var results = Files.createTempDirectory(directory, "results");
        var environment = new LinkedHashMap<String, String>();
        environment.put("PROXY_BOOTSTRAP", proxyTester.getBootstrapAddress());
        environment.put("BROKER_BOOTSTRAP", cluster.getBootstrapServers());
        environment.put("PROXY_MANAGEMENT", "http://127.0.0.1:" + managementPort);
        environment.put("RESULTS_DIR", results.toString());
        environment.put("RUN_ID", results.getFileName().toString());
        environment.put("THRESHOLD_BYTES", Integer.toString(THRESHOLD_BYTES));
        environment.putAll(knobs);
        var settings = new Settings(environment);
        return new Run(settings, new KafkaLoad(settings), new ProxyProbe(settings.proxyManagement()), new Report(results));
    }

    private static void assertCells(Map<String, String> row, Map<String, String> expected) {
        expected.forEach((column, value) -> assertEquals(value, row.get(column), column + " in " + row));
    }

    private static int freeLoopbackPort() throws IOException {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private record Run(Settings settings, KafkaLoad kafka, ProxyProbe proxy, Report report) {

        Map<String, String> row(String title, String firstCell) throws IOException {
            var lines = Files.readAllLines(settings.resultsDirectory().resolve("summary.md"), UTF_8);
            int header = lines.indexOf("## " + title) + 2;
            assertTrue(header > 1, "no table " + title + " in " + lines);
            var columns = cells(lines.get(header));
            var row = lines.subList(header + 2, lines.size()).stream()
                    .filter(line -> firstCell == null || cells(line).getFirst().equals(firstCell))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no row " + firstCell + " in " + lines));
            var named = new LinkedHashMap<String, String>();
            var values = cells(row);
            assertEquals(columns.size(), values.size(), "the row does not fit its header: " + row);
            for (int column = 0; column < columns.size(); column++) {
                named.putIfAbsent(columns.get(column), values.get(column));
            }
            return named;
        }

        private static List<String> cells(String line) {
            return Arrays.stream(line.substring(1, line.length() - 1).split("\\|")).map(String::strip).toList();
        }
    }
}
