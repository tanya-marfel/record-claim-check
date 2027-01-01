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
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Runs {@code deploy/loadtest/client.sh} against stand-ins for Kafka's tools that print in their format. */
@DisabledOnOs(OS.WINDOWS)
class LoadTestClientTest {

    private static final String SHAPE = "2x100";

    @TempDir
    Path directory;

    @BeforeEach
    void installTools() throws IOException {
        produceWithRequestMillis("20 20 20", 2);
        consume(2);
        ShellScripts.standIn(tools(), "timeout", "shift\nexec \"$@\"\n");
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

    @Test
    void anIncompleteBacklogStopsTheStep() throws Exception {
        produceWithRequestMillis("20", 10484);

        var run = client("backlog");

        run.assertFailedWith("the backlog is incomplete");
        run.assertPrinted("- backlog: 10484 of 10485 records acknowledged, 2 in a produce request on average");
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

    private void produceWithRequestMillis(String millisOfEachCall, int acknowledged) throws IOException {
        var millis = Files.writeString(directory.resolve("millis"), millisOfEachCall.replace(' ', '\n') + "\n", UTF_8);
        ShellScripts.standIn(tools(), "kafka-producer-perf-test.sh", """
                millis=$(head -n 1 '%1$s')
                sed 1d '%1$s' > '%1$s.rest'
                mv '%1$s.rest' '%1$s'
                echo '%2$d records sent, 1.0 records/sec (1.00 MB/sec), 5.00 ms avg latency, 9 ms 99.9th.'
                echo 'producer-metrics:records-per-request-avg:{client-id=perf} : 2.000'
                echo "producer-metrics:request-latency-max:{client-id=perf} : $millis.000"
                """.formatted(millis, acknowledged));
    }

    private void consume(int records) throws IOException {
        ShellScripts.standIn(tools(), "kafka-consumer-perf-test.sh", """
                echo 'start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms'
                echo '2027-01-01 00:00:00:000, 2027-01-01 00:00:01:000, 1.0, 1.0, %d, 2.0, 3000, 7'
                """.formatted(records));
    }

    private void successfulPuts(int count) throws IOException {
        ShellScripts.standIn(tools(), "wget", """
                echo 'claim_check_store_call_duration_seconds_count{operation="put",outcome="%s"} 1'
                """.formatted(count > 0 ? "success" : "timeout"));
    }

    private Path tools() {
        return directory.resolve("bin");
    }

    private ShellScripts.Run client(String... command) throws IOException, InterruptedException {
        var settings = Map.ofEntries(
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
                entry("LAG_TIMEOUT_SECONDS", "60"));
        return ShellScripts.run("client.sh", tools(), settings, List.of(command));
    }
}
