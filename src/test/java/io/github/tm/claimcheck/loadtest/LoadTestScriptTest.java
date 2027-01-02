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
import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs {@code deploy/loadtest/loadtest.sh} against a stand-in for {@code docker}. */
@DisabledOnOs(OS.WINDOWS)
class LoadTestScriptTest {

    private static final String SETTINGS = """
            BUCKET_NAME=example-claim-checks-loadtest
            BUCKET_REGION=eu-west-1
            ROLE_ARN=arn:aws:iam::111122223333:role/claim-check/loadtest
            EXTERNAL_ID=example-external-id-change-me
            BATCH_SHAPES=1x1048577
            SKIP_BUILD=true
            """;

    private static final String HEALTHY_PROXY_LOG = """
            [1.000s] GC(0) Pause Young (Allocation Failure) 30M->20M(64M) 10.000ms
            [2.000s] GC(1) Pause Young (Allocation Failure) 40M->12M(64M) 5.000ms
            """;

    @TempDir
    Path directory;

    private Path results;
    private Path calls;
    private Path proxyLog;

    @BeforeEach
    void installDocker() throws IOException {
        results = directory.resolve("results");
        calls = directory.resolve("docker-calls.log");
        proxyLog = Files.writeString(directory.resolve("proxy.log"), HEALTHY_PROXY_LOG, UTF_8);
        dockerThatFailsOn("nothing-fails");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            BUCKET_NAME=                              | BUCKET_NAME is not set
            BUCKET_NAME='bucket" injected: true'      | BUCKET_NAME has a character that is not allowed
            ROLE_ARN='arn: {}'                        | ROLE_ARN has a character that is not allowed
            EXTERNAL_ID='two words'                   | EXTERNAL_ID has a character that is not allowed
            STORE=gcs                                 | STORE must be aws or localstack
            THRESHOLD_BYTES=0                         | THRESHOLD_BYTES must be a positive whole number
            THRESHOLD_BYTES=1023                      | THRESHOLD_BYTES must be at least 1024
            BATCH_SAMPLES=0                           | BATCH_SAMPLES must be a positive whole number
            BATCH_SHAPES='1x1; true'                  | BATCH_SHAPES has a character that is not allowed
            BATCH_SHAPES=1048577                      | BATCH_SHAPES must be {records}x{bytes}
            LAG_SHAPE=0x2097152                       | LAG_SHAPE must be {records}x{bytes}
            BATCH_SHAPES='1x1048577 4x1024'           | BATCH_SHAPES has values of 1024 bytes, which are not offloaded
            STEADY_SHAPE=4x1048576                    | STEADY_SHAPE has values of 1048576 bytes, which are not offloaded
            MAX_VALUE_BYTES='1 2'                     | MAX_VALUE_BYTES has a character that is not allowed
            MAX_FETCH_RESTORED_BYTES='*'              | MAX_FETCH_RESTORED_BYTES has a character that is not allowed
            MAX_FETCH_RESTORED_RECORDS=0              | MAX_FETCH_RESTORED_RECORDS must be a positive whole number
            BATCH_SHAPES='  '                         | BATCH_SHAPES lists nothing
            LAG_CONSUMERS='  '                        | LAG_CONSUMERS lists nothing
            LAG_CONSUMERS='1 0'                       | LAG_CONSUMERS must list positive whole numbers
            CONSUMER_TIMEOUT_MILLIS=0                 | CONSUMER_TIMEOUT_MILLIS must be a positive whole number
            BATCH_SHAPES=                             | BATCH_SHAPES is not set
            LAG_CONSUMERS=""                          | LAG_CONSUMERS is not set
            LAG_SHAPE=                                | LAG_SHAPE is not set
            STEADY_SECONDS=                           | STEADY_SECONDS is not set
            BATCH_SHAPES=1x16777217                   | BATCH_SHAPES has values of 16777217 bytes, which the filter rejects
            MAX_VALUE_BYTES=2000000                   | LAG_SHAPE has values of 2097152 bytes, which the filter rejects
            MAX_VALUE_BYTES=                          | MAX_VALUE_BYTES is empty
            MAX_FETCH_RESTORED_BYTES=                 | MAX_FETCH_RESTORED_BYTES is empty
            MAX_FETCH_RESTORED_RECORDS=""             | MAX_FETCH_RESTORED_RECORDS is empty
            PROXY_CPUS=                               | PROXY_CPUS is empty
            PROXY_MEMORY=                             | PROXY_MEMORY is empty
            PROXY_HEAP=                               | PROXY_HEAP is empty
            PRODUCER_HEAP=                            | PRODUCER_HEAP is empty
            S3_DELAY_MILLIS=-1                        | S3_DELAY_MILLIS has a character that is not allowed
            S3_DELAY_MILLIS=60001                     | S3_DELAY_MILLIS must be at most 60000
            S3_DELAY_MILLIS=500                       | S3_DELAY_MILLIS needs STORE=localstack
            """)
    void anInvalidSettingIsRefusedBeforeAnyContainer(String override, String message) throws Exception {
        var run = loadTest(SETTINGS + override + "\n");

        run.assertFailedWith(message);
        assertFalse(Files.exists(calls), "docker was called");
    }

    @Test
    void theAwsStoreKeepsTheEndpointsOfAws() throws Exception {
        loadTest(SETTINGS).assertSucceeded();

        assertFalse(generated("proxy-config.yaml").contains("endpointOverride"));
        assertFalse(dockerCalls().contains("compose.localstack.yaml"));
        assertTrue(generated("mappings.yaml").contains("    externalId: \"example-external-id-change-me\"\n"));
    }

    @Test
    void theFilterGetsTheThresholdSoThatASmallerValueLimitIsAccepted() throws Exception {
        var smallShapes = "BATCH_SHAPES=1x4096\nLAG_SHAPE=1x4096\nSTEADY_SHAPE=1x4096\n";

        loadTest(SETTINGS + smallShapes + "THRESHOLD_BYTES=1024\nMAX_VALUE_BYTES=65536\n").assertSucceeded();

        assertTrue(generated("proxy-config.yaml").contains("      thresholdBytes: 1024\n      maxValueBytes: 65536\n"),
                generated("proxy-config.yaml"));
    }

    @Test
    void theLocalStackStoreIsReachedThroughToxiproxyWithoutADelay() throws Exception {
        loadTest(SETTINGS + "STORE=localstack\n").assertSucceeded();

        assertTrue(generated("proxy-config.yaml").contains("endpointOverride: http://toxiproxy:4566"));
        assertTrue(dockerCalls().contains("compose.localstack.yaml"));
        assertFalse(dockerCalls().contains("toxic add"), dockerCalls());
        assertTrue(summary().contains("- artificial S3 delay: none\n"), summary());
    }

    @Test
    void aDelayedRehearsalAddsAToxicAndSaysSo() throws Exception {
        loadTest(SETTINGS + "STORE=localstack\nS3_DELAY_MILLIS=500\n").assertSucceeded();

        assertTrue(dockerCalls().contains("toxic add --type latency --attribute latency=500 store"), dockerCalls());
        assertTrue(summary().contains("artificial S3 delay: 500 ms on each response"), summary());
    }

    @Test
    void theDelayIsAddedOnlyOnceToxiproxyIsReady() throws Exception {
        docker(on("up --detach --wait --force-recreate toxiproxy", "touch '%s'".formatted(toxiproxyReady())),
                on("toxic add", "[ -e '%s' ] || exit 1".formatted(toxiproxyReady())));

        loadTest(SETTINGS + "STORE=localstack\nS3_DELAY_MILLIS=500\n").assertSucceeded();
    }

    private Path toxiproxyReady() {
        return directory.resolve("toxiproxy-ready");
    }

    @Test
    void theProxyIsAskedForItsUptimeUnderATimeLimit() throws Exception {
        loadTest(SETTINGS).assertSucceeded();

        assertTrue(dockerCalls().contains("exec claim-check-proxy timeout -k 5 15 sh -c"), dockerCalls());
    }

    @Test
    void aStepReportsTheHeapFromTheGcLog() throws Exception {
        loadTest(SETTINGS).assertSucceeded();

        assertSummaryContains("- peak heap after a GC: 20 MiB\n- GC pauses: 2, 15.0 ms, 0.15% of 10 s up\n");
        assertSummaryContains("- proxy: running, peak container memory 1048576 bytes\n");
        assertFalse(summary().contains("ran out of heap"), summary());
    }

    @Test
    void aStepSaysWhenTheProxyRanOutOfHeap() throws Exception {
        Files.writeString(proxyLog, "Terminating due to java.lang.OutOfMemoryError: Java heap space\n", UTF_8);

        loadTest(SETTINGS).assertSucceeded();

        assertSummaryContains("- **the proxy ran out of heap**\n");
    }

    @Test
    void aStepWithoutAGcPauseDoesNotReportAHeapPeak() throws Exception {
        Files.writeString(proxyLog, "[1.000s] Using G1\n", UTF_8);

        loadTest(SETTINGS).assertSucceeded();

        assertSummaryContains("- peak heap after a GC: unknown, no GC pause was logged\n");
    }

    @Test
    void aStepWithoutAProxyToAskReportsWhatItCan() throws Exception {
        dockerThatFailsOn("exec claim-check-proxy");

        loadTest(SETTINGS).assertSucceeded();

        assertSummaryContains("peak container memory unknown bytes");
        assertSummaryContains("- GC pauses: 2, 15.0 ms, share unknown\n");
    }

    @Test
    void aStepListsOnlyTheFilterCountersAboveZero() throws Exception {
        loadTest(SETTINGS).assertSucceeded();

        assertSummaryContains("claim_check_fetch_partitions_cut_total{cause=\"time_limit\"} 2.0\n");
        assertFalse(summary().contains("fetch_limit"), summary());
    }

    @Test
    void aStepThatFailsStillReportsTheHeapAndIsNotDone() throws Exception {
        dockerThatFailsOn("client.sh batch");

        var run = loadTest(SETTINGS);

        run.assertFailedWith("step batch-1x1048577 did not finish");
        assertSummaryContains("- peak heap after a GC: 20 MiB\n");
        assertFalse(run.output().contains("DONE"), run.output());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            THRESHOLD_BYTES=99999999
            BUCKET_NAME=
            fail() { exit 3; }; fail
            """)
    void downRemovesTheContainersWhateverTheSettingsSay(String override) throws Exception {
        var run = loadTest(SETTINGS + override + "\n", "down");

        run.assertSucceeded();
        assertTrue(dockerCalls().contains("compose --project-name claim-check-loadtest down --volumes --remove-orphans"),
                dockerCalls());
    }

    @Test
    void downNeedsNoEnvFile() throws Exception {
        var run = ShellScripts.run("loadtest.sh", directory.resolve("bin"), Map.of(),
                List.of(directory.resolve("deleted.env").toString(), "down"));

        run.assertSucceeded();
        assertTrue(dockerCalls().contains("down --volumes --remove-orphans"), dockerCalls());
    }

    @ParameterizedTest
    @ValueSource(strings = {"TERM", "HUP"})
    void aSignalStopsTheLoadWhileItIsStillRunning(String signal) throws Exception {
        docker(aLoadThatKeepsRunning());

        var run = signalWhileTheLoadRuns(signal);

        assertEquals(130, run.exitCode(), run.output());
        assertTrue(dockerCalls().contains("kill client"), dockerCalls());
        assertFalse(run.output().contains("DONE"), run.output());
    }

    @Test
    void aSecondSignalDoesNotAbortTheCleanup() throws Exception {
        docker(aLoadThatKeepsRunning(), on("kill client", "kill -TERM $PPID"));

        var run = signalWhileTheLoadRuns("TERM");

        assertEquals(130, run.exitCode(), run.output());
    }

    @Test
    void aLoadThatCouldNotBeStoppedIsReported() throws Exception {
        docker(aLoadThatKeepsRunning(), on("kill client", "exit 1"));

        var run = signalWhileTheLoadRuns("TERM");

        run.assertFailedWith("the load could not be stopped: run the down command");
    }

    @ParameterizedTest
    @ValueSource(strings = {"logs claim-check-proxy", "inspect"})
    void aProxyThatCannotBeReadAfterAStepFailsTheRun(String dockerCommand) throws Exception {
        dockerThatFailsOn(dockerCommand);

        var run = loadTest(SETTINGS);

        assertNotEquals(0, run.exitCode(), run.output());
        assertFalse(run.output().contains("DONE"), run.output());
        assertSummaryContains("## batch-1x1048577\n");
    }

    private ShellScripts.Run signalWhileTheLoadRuns(String signal) throws IOException, InterruptedException {
        var script = startLoadTest(SETTINGS, "batch");
        var load = runningLoad();
        send(signal, script.process());
        var run = script.await();
        assertTrue(load.isAlive(), "the script waited for the load to end");
        load.destroyForcibly();
        return run;
    }

    private String aLoadThatKeepsRunning() {
        return on("client.sh batch", "echo $$ > '%s'; exec sleep 30".formatted(loadPid()));
    }

    private Path loadPid() {
        return directory.resolve("load.pid");
    }

    private ProcessHandle runningLoad() throws IOException, InterruptedException {
        var deadline = Instant.now().plusSeconds(30);
        while (!Files.exists(loadPid()) || !Files.readString(loadPid(), UTF_8).endsWith("\n")) {
            assertTrue(Instant.now().isBefore(deadline), "the load did not start");
            Thread.sleep(20);
        }
        return ProcessHandle.of(Long.parseLong(Files.readString(loadPid(), UTF_8).strip())).orElseThrow();
    }

    private static void send(String signal, Process process) throws IOException, InterruptedException {
        new ProcessBuilder("kill", "-s", signal, Long.toString(process.pid())).inheritIO().start().waitFor();
    }

    private void dockerThatFailsOn(String argument) throws IOException {
        docker(on(argument, "exit 1"));
    }

    private static String on(String argument, String action) {
        return "case \"$*\" in *'%s'*) %s ;; esac".formatted(argument, action);
    }

    private void docker(String... reactions) throws IOException {
        ShellScripts.standIn(directory.resolve("bin"), "docker", """
                echo "$*" >> '%s'
                %s
                case "$*" in
                    *'ps --all --quiet proxy') echo claim-check-proxy ;;
                    logs*) cat '%s' ;;
                    inspect*) echo running ;;
                    *memory.peak) echo 1048576 ;;
                    *VM.uptime*) echo '10.000 s' ;;
                    *'client.sh metrics')
                        echo 'claim_check_fetch_partitions_cut_total{cause="fetch_limit"} 0.0'
                        echo 'claim_check_fetch_partitions_cut_total{cause="time_limit"} 2.0' ;;
                esac
                """.formatted(calls, String.join("\n", reactions), proxyLog));
    }

    private ShellScripts.Run loadTest(String settings) throws IOException, InterruptedException {
        return loadTest(settings, "batch");
    }

    private ShellScripts.Run loadTest(String settings, String command) throws IOException, InterruptedException {
        return startLoadTest(settings, command).await();
    }

    private ShellScripts.Running startLoadTest(String settings, String command) throws IOException {
        var envFile = Files.writeString(directory.resolve("test.env"), settings, UTF_8);
        return ShellScripts.start("loadtest.sh", directory.resolve("bin"),
                Map.of("RESULTS_ROOT", results.toString(), "RUN_ID", "test"),
                List.of(envFile.toString(), command));
    }

    private String generated(String file) throws IOException {
        return Files.readString(results.resolve("test/config").resolve(file), UTF_8);
    }

    private String summary() throws IOException {
        return Files.readString(results.resolve("test/summary.md"), UTF_8);
    }

    private void assertSummaryContains(String text) throws IOException {
        assertTrue(summary().contains(text), summary());
    }

    private String dockerCalls() throws IOException {
        return Files.readString(calls, UTF_8);
    }
}
