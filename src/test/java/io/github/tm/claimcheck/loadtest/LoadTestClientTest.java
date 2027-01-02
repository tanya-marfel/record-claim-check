/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Map.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs {@code deploy/loadtest/client.sh} against stand-ins for Kafka's tools that print in their format. */
@DisabledOnOs(OS.WINDOWS)
class LoadTestClientTest {

    private static final String SHAPE = "2x100";

    @TempDir
    Path directory;

    @BeforeEach
    void installTools() throws IOException {
        acknowledgePrimers(1);
        produceWithRequestMillis("20 20 20", 2);
        consume(2);
        successfulPuts(1);
        ShellScripts.standIn(tools(), "timeout", """
                echo "$*" >> '%s'
                shift 3
                exec "$@"
                """.formatted(timeLimits()));
        ShellScripts.standIn(tools(), "kafka-topics.sh", "");
    }

    @Test
    void aBatchShapeReportsTheMedianAndTheWorstOfItsSamples() throws Exception {
        produceWithRequestMillis("30 10 20", 2);

        var run = client("batch", SHAPE);

        run.assertSucceeded();
        run.assertPrinted("- 2x100: 3 of 3 batches acknowledged, 3 fetched back\n");
        run.assertPrinted("  - produce request ms: median 20, worst 30\n");
        run.assertPrinted("  - fetch ms: median 7, worst 7\n");
        run.assertPrinted("  - records in a produce request, fewest: 2\n");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            10 21       | median 15.5, worst 21
            40 10 30 20 | median 25, worst 40
            """)
    void theMedianOfAnEvenNumberOfSamplesLiesBetweenTheMiddleTwo(String millis, String reported) throws Exception {
        produceWithRequestMillis(millis, 2);

        var run = client(Map.of("BATCH_SAMPLES", String.valueOf(millis.split(" ").length)), "batch", SHAPE);

        run.assertSucceeded();
        run.assertPrinted("  - produce request ms: " + reported + "\n");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            0 | 2 | 0 of 3 batches acknowledged, 0 fetched back
            2 | 1 | 3 of 3 batches acknowledged, 0 fetched back
            """)
    void aBatchCountsOnlyWhatWasAcknowledgedAndReadBack(int acknowledged, int read, String counts) throws Exception {
        produceWithRequestMillis("20 20 20", acknowledged);
        consume(read);

        var run = client("batch", SHAPE);

        run.assertSucceeded();
        run.assertPrinted(counts);
        run.assertPrinted("  - fetch ms: none\n");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            10485 | 2 of 2 consumers read all 10485 records within 60 s
            10484 | 0 of 2 consumers read all 10485 records within 60 s
            """)
    void aLaggingConsumerCountsOnlyWhenItReadsTheWholeBacklog(int read, String counts) throws Exception {
        consume(read);

        var run = client("lag", "2");

        run.assertSucceeded();
        run.assertPrinted(counts);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            1048576 | 0.0002
            199     | 0.0001
            """)
    void aValueThatCameBackShorterThanItWasSentFailsTheWarmUp(String thresholdBytes, String megabytes)
            throws Exception {
        produceWithRequestMillis("20", 1);
        consume(1, megabytes);

        var run = client(Map.of("THRESHOLD_BYTES", thresholdBytes), "warm-up");

        run.assertFailedWith("the value did not come back");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            lag 1  | 10485 | 0 of 1 consumers read all 10485 records
            steady | 8     | - consumer group 1: read 8 of 8 records, without their full values
            """)
    void recordsReadWithoutTheirFullValuesAreNotCountedAsRestored(String command, int read, String reported)
            throws Exception {
        consume(read, "0.0001");

        var run = client(command.split(" "));

        run.assertPrinted(reported);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            wait-live | -k 1 2 wget
            metrics   | -k 5 10 wget
            """)
    void aProbeOfTheProxyIsGivenATimeLimit(String command, String limit) throws Exception {
        client(command).assertSucceeded();

        assertTrue(Files.readString(timeLimits(), UTF_8).startsWith(limit),
                Files.readString(timeLimits(), UTF_8));
    }

    @Test
    void anIncompleteBacklogStopsTheStep() throws Exception {
        produceWithRequestMillis("20", 10484);

        var run = client("backlog");

        run.assertFailedWith("the backlog is incomplete");
        run.assertPrinted("- backlog: 10484 of 10485 records acknowledged, 2 in a produce request on average");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            10485 | 0
            10485 | 10484
            """)
    void aBacklogThatWasNotOffloadedStopsTheStep(int acknowledged, int offloaded) throws Exception {
        produceWithRequestMillis("20", acknowledged);
        successfulPuts(offloaded);

        var run = client("backlog");

        run.assertFailedWith("only " + offloaded + " of 10485 values were offloaded");
    }

    @Test
    void aBacklogThatWasOffloadedPasses() throws Exception {
        produceWithRequestMillis("20", 10485);
        successfulPuts(10485);

        client("backlog").assertSucceeded();
    }

    @Test
    void aBacklogTooSmallForOneValueIsRefused() throws Exception {
        var run = client(Map.of("LAG_SHAPE", "4x2097152"), "backlog");

        run.assertFailedWith("LAG_BACKLOG_MIB holds no value of LAG_SHAPE");
        assertFalse(Files.exists(producerArguments()), "a producer was started");
    }

    @Test
    void aSteadyRateTooLowForItsProducersIsRefused() throws Exception {
        var run = client(Map.of("STEADY_PRODUCERS", "10"), "steady");

        run.assertFailedWith("each of the 10 steady producers would send nothing");
        assertFalse(Files.exists(producerArguments()), "a producer was started");
    }

    @Test
    void theProducerMetricsCoverTheWholeRun() throws Exception {
        client("batch", SHAPE).assertSucceeded();

        assertTrue(Files.readString(producerArguments(), UTF_8).contains("metrics.sample.window.ms=86400000"));
    }

    @Test
    void eachMeasuredTopicIsUsedOnceBeforeItIsTimed() throws Exception {
        client("batch", SHAPE).assertSucceeded();

        var records = Files.readAllLines(producerArguments(), UTF_8).stream()
                .map(arguments -> arguments.replaceAll(".*--topic (\\S+) --num-records (\\d+).*", "$1 $2"))
                .toList();
        var topic = "loadtest.batch-test-2x100-1";
        assertEquals(List.of(topic + " 1", topic + " 2", topic + " 2", topic + " 2"), records);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            0 | 2
            1 | 0
            """)
    void aShapeWithoutAPrimedSampleIsNotTimedAndFailsTheStep(int primersAcknowledged, int read) throws Exception {
        acknowledgePrimers(primersAcknowledged);
        consume(read);

        var run = client("batch", SHAPE);

        run.assertFailedWith("no sample of 2x100 could be primed");
        run.assertPrinted("- 2x100: 0 of 0 batches acknowledged, 0 fetched back\n");
        run.assertPrinted("  - samples not timed because priming failed: 3\n");
        var arguments = Files.readString(producerArguments(), UTF_8);
        assertFalse(arguments.contains("--num-records 2 "), arguments);
    }

    @Test
    void aSampleThatFailedIsFollowedByAFreshTopic() throws Exception {
        produceWithRequestMillis("20 20 20", 0);

        client("batch", SHAPE).assertSucceeded();

        var arguments = Files.readString(producerArguments(), UTF_8);
        assertTrue(arguments.contains("loadtest.batch-test-2x100-3 "), arguments);
    }

    @Test
    void theWarmUpPassesWhenTheValueWasOffloadedAndCameBack() throws Exception {
        produceWithRequestMillis("20", 1);
        consume(1);
        successfulPuts(1);

        client("warm-up").assertSucceeded();
    }

    @Test
    void theWarmUpFailsWhenTheValueWasNotOffloaded() throws Exception {
        produceWithRequestMillis("20", 1);
        successfulPuts(0);

        var run = client("warm-up");

        run.assertFailedWith("the proxy did not offload a value");
        assertFalse(Files.exists(directory.resolve("raw/warm-up.consume")));
    }

    @Test
    void aSteadyProducerWithoutAFinalReportIsNamedAndFailsTheStep() throws Exception {
        ShellScripts.standIn(tools(), "kafka-producer-perf-test.sh", "");

        var run = client("steady");

        run.assertFailedWith("a steady producer gave no final report");
        run.assertPrinted("- producer 1, of 8 records: no final report, see ");
        run.assertPrinted("- consumer group 1: read ");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            batch 2x100 | 180
            backlog     | 60
            steady      | 181
            """)
    void aProducerThatHangsIsKilledAfterItsTimeLimit(String command, int limitSeconds) throws Exception {
        produceWithRequestMillis("20 20 20", 10485);
        successfulPuts(10485);

        client(command.split(" "));

        var producers = Files.readAllLines(timeLimits(), UTF_8).stream()
                .filter(call -> call.contains("kafka-producer-perf-test.sh"))
                .toList();
        assertFalse(producers.isEmpty(), "no producer ran under a time limit");
        assertTrue(producers.stream().allMatch(call -> call.startsWith("-k 10 " + limitSeconds + " ")),
                producers.toString());
    }

    private Path timeLimits() {
        return directory.resolve("time-limits");
    }

    private void produceWithRequestMillis(String millisOfEachCall, int acknowledged) throws IOException {
        var millis = Files.writeString(directory.resolve("millis"), millisOfEachCall.replace(' ', '\n') + "\n", UTF_8);
        ShellScripts.standIn(tools(), "kafka-producer-perf-test.sh", """
                echo "$*" >> '%3$s'
                case "$*" in *'--num-records 1 '*) echo "$(cat '%4$s') records sent, 99.9th."; exit 0 ;; esac
                millis=$(head -n 1 '%1$s')
                sed 1d '%1$s' > '%1$s.rest'
                mv '%1$s.rest' '%1$s'
                echo '%2$d records sent, 1.0 records/sec (1.00 MB/sec), 5.00 ms avg latency, 9 ms 99.9th.'
                echo 'producer-metrics:records-per-request-avg:{client-id=perf} : 2.000'
                echo "producer-metrics:request-latency-max:{client-id=perf} : $millis.000"
                """.formatted(millis, acknowledged, producerArguments(), directory.resolve("primers-acknowledged")));
    }

    private void consume(int records) throws IOException {
        consume(records, "1.0");
    }

    private void consume(int records, String megabytes) throws IOException {
        ShellScripts.standIn(tools(), "kafka-consumer-perf-test.sh", """
                echo 'start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms'
                echo '2027-01-01 00:00:00:000, 2027-01-01 00:00:01:000, %s, 1.0, %d, 2.0, 3000, 7'
                """.formatted(megabytes, records));
    }

    private void successfulPuts(int count) throws IOException {
        ShellScripts.standIn(tools(), "wget", """
                echo 'claim_check_store_call_duration_seconds_count{operation="put",outcome="success"} %d'
                echo 'claim_check_store_call_duration_seconds_count{operation="put",outcome="timeout"} 3'
                """.formatted(count));
    }

    private void acknowledgePrimers(int count) throws IOException {
        Files.writeString(directory.resolve("primers-acknowledged"), count + "\n", UTF_8);
    }

    private Path producerArguments() {
        return directory.resolve("producer-arguments");
    }

    private Path tools() {
        return directory.resolve("bin");
    }

    private ShellScripts.Run client(String... command) throws IOException, InterruptedException {
        return client(Map.of(), command);
    }

    private ShellScripts.Run client(Map<String, String> overrides, String... command)
            throws IOException, InterruptedException {
        var settings = new HashMap<>(Map.ofEntries(
                entry("KAFKA_BIN", tools().toString()),
                entry("RAW_DIR", directory.resolve("raw").toString()),
                entry("RUN_ID", "test"),
                entry("THRESHOLD_BYTES", "1048576"),
                entry("PRODUCER_HEAP", "64m"),
                entry("CONSUMER_HEAP", "64m"),
                entry("CONSUMER_TIMEOUT_MILLIS", "1000"),
                entry("BATCH_SAMPLES", "3"),
                entry("LAG_SHAPE", "4x100"),
                entry("LAG_PARTITIONS", "1"),
                entry("LAG_BACKLOG_MIB", "1"),
                entry("LAG_TIMEOUT_SECONDS", "60"),
                entry("STEADY_SHAPE", "4x100"),
                entry("STEADY_BATCHES_PER_SECOND", "2"),
                entry("STEADY_SECONDS", "1"),
                entry("STEADY_PRODUCERS", "1"),
                entry("STEADY_CONSUMERS", "1"),
                entry("STEADY_PARTITIONS", "1")));
        settings.putAll(overrides);
        return ShellScripts.run("client.sh", tools(), settings, List.of(command));
    }
}
