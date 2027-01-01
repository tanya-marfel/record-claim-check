/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Appends Markdown to {@code summary.md} in the results directory, and prints it. */
final class Report {

    static final String STORE_CALLS = "claim_check_store_call_duration_seconds";

    private final Path summary;

    Report(Path resultsDirectory) {
        this.summary = resultsDirectory.resolve("summary.md");
    }

    /** Adds rows to the table under {@code title}, which may no longer be the last one of the file. */
    void table(String title, String header, Object... rows) {
        var heading = "\n## " + title + "\n";
        if (!content().contains(heading)) {
            var separator = "| --- ".repeat((int) header.chars().filter(character -> character == '|').count() - 1) + "|";
            append(heading + "\n" + header + "\n" + separator + "\n");
        }
        for (var row : rows) {
            insertAtEndOfSection(heading, row + "\n");
        }
    }

    void text(String markdown) {
        append("\n" + markdown + "\n");
    }

    /** What the filter counted between two readings, on one line of a table. */
    static String filterCounters(ProxyMetrics gained) {
        if (gained.isUnavailable()) {
            return "- | - | - | - | - | - | - | -";
        }
        return String.format(Locale.ROOT, "%.0f | %.0f | %.0f | %.0f | %.0f | %.0f | %.0f | %.0f",
                gained.sum("claim_check_produce_requests_failed_total", Map.of()),
                gained.sum("claim_check_fetch_partitions_failed_total", Map.of()),
                gained.sum("claim_check_fetch_partitions_cut_total", Map.of("cause", "fetch_limit")),
                gained.sum("claim_check_fetch_partitions_cut_total", Map.of("cause", "time_limit")),
                gained.sum("claim_check_fetch_downloads_timed_out_total", Map.of()),
                failedStoreCalls(gained),
                gained.sum(STORE_CALLS + "_count", Map.of("outcome", "timeout")),
                gained.sum("claim_check_credential_lookups_rejected_total", Map.of()));
    }

    static final String FILTER_COUNTERS_HEADER = "produce requests failed | fetch partitions failed | cut: fetch limit "
            + "| cut: time limit | downloads timed out | failed store calls | store calls timed out "
            + "| credential lookups rejected";

    static double failedStoreCalls(ProxyMetrics gained) {
        return gained.sum(STORE_CALLS + "_count", Map.of())
                - gained.sum(STORE_CALLS + "_count", Map.of("outcome", "success"));
    }

    /** Count, median, 99th percentile and the bucket bound above every call, in seconds. */
    static String storeCallSeconds(ProxyMetrics gained, String operation) {
        var labels = Map.of("operation", operation);
        double calls = gained.sum(STORE_CALLS + "_count", labels);
        if (gained.isUnavailable()) {
            return "- | - | - | -";
        }
        if (calls == 0) {
            return "0 | - | - | -";
        }
        return String.format(Locale.ROOT, "%.0f | %.2f | %.2f | %s", calls,
                gained.quantile(STORE_CALLS, labels, 0.5),
                gained.quantile(STORE_CALLS, labels, 0.99),
                boundOfEveryStoreCall(gained, labels));
    }

    private static String boundOfEveryStoreCall(ProxyMetrics gained, Map<String, String> labels) {
        double largestFiniteBound = gained.quantile(STORE_CALLS, labels, 1);
        boolean someCallWasSlower = Double.isInfinite(gained.upperBound(STORE_CALLS, labels));
        return String.format(Locale.ROOT, someCallWasSlower ? "> %.2f" : "%.2f", largestFiniteBound);
    }

    private void insertAtEndOfSection(String heading, String line) {
        System.out.print(line);
        var content = content();
        int nextSection = content.indexOf("\n\n", content.indexOf(heading) + heading.length() + 1);
        int end = nextSection < 0 ? content.length() : nextSection + 1;
        write(content.substring(0, end) + line + content.substring(end));
    }

    private String content() {
        try {
            return Files.exists(summary) ? Files.readString(summary, UTF_8) : "";
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void append(String text) {
        System.out.print(text);
        write(content() + text);
    }

    private void write(String content) {
        try {
            Files.writeString(summary, content, UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
