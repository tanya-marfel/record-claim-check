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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LoadGeneratorMeasurementsTest {

    private static final String BUCKET_SAMPLES = """
            # TYPE claim_check_store_call_duration_seconds histogram
            claim_check_store_call_duration_seconds_bucket{operation="get",outcome="success",le="0.5"} %d
            claim_check_store_call_duration_seconds_bucket{operation="get",outcome="success",le="1.0"} %d
            claim_check_store_call_duration_seconds_bucket{operation="get",outcome="success",le="+Inf"} %d
            claim_check_store_call_duration_seconds_count{operation="get",outcome="success"} %d
            claim_check_store_call_duration_seconds_count{operation="get",outcome="timeout"} %d
            """;

    @TempDir
    Path directory;

    @Test
    void aBatchShapeListGivesRecordsAndValueBytes() {
        var shapes = BatchShape.parseList("1x1048577  8x2097152,2x10");

        assertEquals(List.of(new BatchShape(1, 1_048_577), new BatchShape(8, 2_097_152), new BatchShape(2, 10)), shapes);
    }

    @ParameterizedTest
    @ValueSource(strings = { "8", "0x10", "8x0", "8x-1", "x10", "8MiB" })
    void aMalformedBatchShapeIsRefused(String shape) {
        assertThrows(IllegalArgumentException.class, () -> BatchShape.parse(shape));
    }

    @ParameterizedTest
    @ValueSource(strings = { "0", "-1", "1.5", "ten" })
    void aSettingThatIsNotAPositiveWholeNumberIsRefused(String value) {
        var settings = new Settings(Map.of("BATCH_SAMPLES", value));

        assertThrows(IllegalArgumentException.class, settings::batchSamples);
    }

    @Test
    void anUnsetSettingHasItsDefault() {
        var settings = new Settings(Map.of("STEADY_SECONDS", " "));

        assertEquals(Duration.ofSeconds(600), settings.steadyDuration());
    }

    @Test
    void percentilesAreTheNearestRank() {
        var latencies = latenciesOfMillis(10, 20, 30, 40);

        assertEquals(20, latencies.percentileMillis(50));
        assertEquals(40, latencies.percentileMillis(99));
    }

    @Test
    void theGainBetweenTwoReadingsCountsOnlyWhatHappenedInBetween() {
        var before = bucketsOf(4, 4, 4, 4, 1);
        var after = bucketsOf(6, 8, 8, 8, 3);

        var gained = after.since(before);

        assertEquals(6, gained.sum(Report.STORE_CALLS + "_count", Map.of("operation", "get")));
        assertEquals(2, Report.failedStoreCalls(gained));
    }

    @Test
    void aQuantileIsInterpolatedWithinItsBucket() {
        var calls = bucketsOf(2, 4, 4, 4, 0);

        assertEquals(0.5, calls.quantile(Report.STORE_CALLS, Map.of("operation", "get"), 0.5));
        assertEquals(0.75, calls.quantile(Report.STORE_CALLS, Map.of("operation", "get"), 0.75));
    }

    @Test
    void aQuantileBeyondTheLastBucketIsThatBucketsBound() {
        var calls = bucketsOf(0, 0, 3, 3, 0);

        assertEquals(1.0, calls.quantile(Report.STORE_CALLS, Map.of("operation", "get"), 0.99));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            2 | 4 | 4 | 1.00
            0 | 0 | 3 | > 1.00
            4 | 4 | 5 | > 1.00
            """)
    void theBoundOfTheStoreCallsIsTheSmallestBucketThatHoldsThemAll(int upToHalf, int upToOne, int all, String bound) {
        var calls = bucketsOf(upToHalf, upToOne, all, all, 0);

        var columns = Report.storeCallSeconds(calls, "get");

        assertTrue(columns.endsWith("| " + bound), columns);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            2027-01-01T00:00:00Z           | 2027-01-01T00:00:10Z           | 2.0 %
            2027-01-01T00:00:00.500000000Z | 2027-01-01T00:00:04.500000000Z | 5.0 %
            2027-01-01T00:00:00Z           | 0001-01-01T00:00:00Z           | -
            """)
    void theShareOfGcPausesIsOverTheWholeLifeOfTheProxy(String startedAt, String measuredUntil, String share)
            throws IOException {
        var log = Files.writeString(directory.resolve("proxy.log"),
                "[1.000s] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 120M->40M(512M) 200.000ms\n", UTF_8);

        new ProxyLogReport(new Report(directory))
                .heap("batch", log, "unknown", "running exit=0 oomKilled=false", startedAt, measuredUntil);

        assertSummaryContains("| 1 | 0 | " + share + " | - | running exit=0 oomKilled=false |");
    }

    @Test
    void theCountersOfAGoneProxyAreShownAsUnknown() {
        assertEquals("- | - | - | - | - | - | - | -", Report.filterCounters(ProxyMetrics.unavailable()));
        assertEquals("- | - | - | -", Report.storeCallSeconds(ProxyMetrics.unavailable(), "get"));
    }

    @Test
    void everyCounterHasItsOwnColumn() {
        var columns = Report.FILTER_COUNTERS_HEADER.split("\\|").length;

        assertEquals(columns, Report.filterCounters(bucketsOf(0, 0, 0, 0, 2)).split("\\|").length);
        assertEquals(columns, Report.filterCounters(ProxyMetrics.unavailable()).split("\\|").length);
    }

    @Test
    void theHeapPeaksComeFromTheGcLinesOfTheProxyLog() {
        var gc = GcLog.parse(Stream.of(
                "[0.005s] Using G1",
                "[1.000s] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 120M->40M(512M) 10.000ms",
                "2027-01-01 00:00:00 INFO  <main> io.kr.pr.StartupShutdownLogger - Kroxylicious is started {}",
                "[2.000s] GC(1) Pause Full (Allocation Failure) 300M->200M(512M) 30.000ms",
                "[4.000s] GC(2) Pause Young (Allocation Failure) 400M->250M(512M) 20.000ms"));

        assertEquals(new GcLog(3, 1, 400, 250, OptionalInt.of(200), 60), gc);
        assertEquals(0.015, gc.pauseShare(Duration.ofSeconds(4)), 0.0001);
    }

    @Test
    void valuesDifferFromEachOtherAndCarryAChecksumOfTheirOwn() {
        var payloads = new Payloads(64);

        var first = payloads.next();
        var second = payloads.next();

        assertFalse(java.util.Arrays.equals(first, second));
        assertArrayEquals(Payloads.checksum(first), Payloads.checksum(first.clone()));
        assertFalse(java.util.Arrays.equals(Payloads.checksum(first), Payloads.checksum(second)));
    }

    @Test
    void thePlanCountsOneUploadPerValueAndOneDownloadPerValueAndConsumer() {
        var settings = new Settings(Map.of("LAG_PARTITIONS", "4", "LAG_SHAPE", "2x1048576", "LAG_BACKLOG_MIB", "9",
                "LAG_CONSUMERS", "1 3"));

        var lagging = new LoadPlan(settings).steps().get(1);

        assertEquals(new LoadPlan.Step("lagging", 16, 64, 16L * 1_048_576, 64L * 1_048_576), lagging);
    }

    @Test
    void aRowJoinsItsOwnTableAfterAnotherTableWasStarted() throws IOException {
        var report = new Report(directory);

        report.table("First", "| a |", "| 1 |");
        report.table("Second", "| b |", "| 2 |");
        report.table("First", "| a |", "| 3 |");

        assertEquals("\n## First\n\n| a |\n| --- |\n| 1 |\n| 3 |\n\n## Second\n\n| b |\n| --- |\n| 2 |\n",
                Files.readString(directory.resolve("summary.md"), UTF_8));
    }

    @Test
    void startUpAndShutdownTimesComeFromTheTimestampedProxyLog() throws IOException {
        var log = Files.writeString(directory.resolve("proxy.log"), """
                2027-01-01T00:00:03.500000000Z 2027-01-01 00:00:03 INFO  <main> x - Kroxylicious is started {}
                2027-01-01T00:00:10.000000000Z 2027-01-01 00:00:10 INFO  <proxy-shutdown-hook> x - Shutting down {}
                2027-01-01T00:00:14.250000000Z 2027-01-01 00:00:14 INFO  <proxy-shutdown-hook> x - Shut down completed {}
                """, UTF_8);

        new ProxyLogReport(new Report(directory)).lifecycle("idle", log, "2027-01-01T00:00:00Z", "143");

        assertSummaryContains("| idle | 3.50 | 4.25 | 143 |");
    }

    @Test
    void aProxyThatWasKilledHasNoShutdownTime() throws IOException {
        var log = Files.writeString(directory.resolve("proxy.log"),
                "2027-01-01T00:00:10.000000000Z x - Shutting down {}\n", UTF_8);

        new ProxyLogReport(new Report(directory)).lifecycle("under-load", log, "2027-01-01T00:00:00Z", "137");

        assertSummaryContains("| under-load | not logged | not logged | 137 |");
    }

    @Test
    void aProxyThatExitedIsReportedWithoutAContainerPeak() throws IOException {
        var log = Files.writeString(directory.resolve("proxy.log"),
                "[1.000s] GC(0) Pause Full (Allocation Failure) 148M->148M(160M) 100.000ms\n", UTF_8);

        new ProxyLogReport(new Report(directory)).heap("lagging-8", log, "unknown", "exited exit=3 oomKilled=false",
                "2027-01-01T00:00:00Z", "2027-01-01T00:00:01Z");

        assertSummaryContains("| lagging-8 | 148 | 148 | 148 | 1 | 1 | 10.0 % | - | exited exit=3 oomKilled=false |");
    }

    private void assertSummaryContains(String text) throws IOException {
        var summary = Files.readString(directory.resolve("summary.md"), UTF_8);
        assertTrue(summary.contains(text), summary);
    }

    private static Latencies latenciesOfMillis(long... millis) {
        var latencies = new Latencies();
        for (long value : millis) {
            latencies.add(value * 1_000_000);
        }
        return latencies;
    }

    private static ProxyMetrics bucketsOf(int upToHalf, int upToOne, int all, int succeeded, int timedOut) {
        return ProxyMetrics.parse(BUCKET_SAMPLES.formatted(upToHalf, upToOne, all, succeeded, timedOut));
    }
}
