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
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;

/** What the proxy's own log says about its heap, its start-up and its shutdown. */
final class ProxyLogReport {

    private static final String STARTED = "Kroxylicious is started";
    private static final String SHUTTING_DOWN = "Shutting down";
    private static final String SHUT_DOWN = "Shut down completed";
    private static final String HEAP_HEADER = "| step | peak heap before a GC (MiB) | peak after a GC (MiB) "
            + "| peak after a full GC (MiB) | GCs | full GCs | time in GC pauses | container memory peak (MiB) "
            + "| proxy at the end |";
    private static final String LIFECYCLE_HEADER =
            "| stop | container start to proxy started (s) | stop signal to shut down completed (s) | exit code |";

    private final Report report;

    ProxyLogReport(Report report) {
        this.report = report;
    }

    void heap(String step, Path log, String containerPeakBytes, String proxyState, String startedAt,
              String measuredUntil) {
        var gc = GcLog.parse(read(log).stream());
        report.table("Proxy heap", HEAP_HEADER, "| " + String.join(" | ",
                step,
                Integer.toString(gc.peakBeforeMib()),
                Integer.toString(gc.peakAfterMib()),
                gc.peakAfterFullMib().isPresent() ? Integer.toString(gc.peakAfterFullMib().getAsInt()) : "-",
                Integer.toString(gc.collections()),
                Integer.toString(gc.fullCollections()),
                shareOfTimeInPauses(gc, Duration.between(Instant.parse(startedAt), Instant.parse(measuredUntil))),
                containerPeakBytes.matches("\\d+") ? Long.toString(Long.parseLong(containerPeakBytes) / 1_048_576) : "-",
                proxyState) + " |");
    }

    private static String shareOfTimeInPauses(GcLog gc, Duration lifeOfTheProcess) {
        return lifeOfTheProcess.isPositive()
                ? String.format(Locale.ROOT, "%.1f %%", gc.pauseShare(lifeOfTheProcess) * 100)
                : "-";
    }

    /** Takes a log written with {@code docker logs --timestamps}. */
    void lifecycle(String step, Path timestampedLog, String startedAt, String exitCode) {
        var lines = read(timestampedLog);
        var started = Optional.of(Instant.parse(startedAt));
        report.table("Start-up and shutdown", LIFECYCLE_HEADER, "| " + String.join(" | ",
                step,
                secondsBetween(started, timeOf(lines, STARTED)),
                secondsBetween(timeOf(lines, SHUTTING_DOWN), timeOf(lines, SHUT_DOWN)),
                exitCode) + " |");
    }

    private static Optional<Instant> timeOf(List<String> lines, String message) {
        return lines.stream()
                .filter(line -> line.contains(message))
                .reduce((earlier, later) -> later)
                .map(line -> Instant.parse(line.substring(0, line.indexOf(' '))));
    }

    private static String secondsBetween(Optional<Instant> from, Optional<Instant> to) {
        if (from.isEmpty() || to.isEmpty()) {
            return "not logged";
        }
        return String.format(Locale.ROOT, "%.2f", Duration.between(from.get(), to.get()).toMillis() / 1000d);
    }

    private static List<String> read(Path log) {
        try {
            return Files.readAllLines(log, UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
