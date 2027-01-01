/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.nio.file.Path;
import java.time.Duration;

/** The command-line entry point of the load test, run by {@code deploy/loadtest/loadtest.sh}. */
public final class LoadGenerator {

    private static final Duration PROXY_START_PATIENCE = Duration.ofSeconds(90);

    private LoadGenerator() {
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length == 0) {
            throw new IllegalArgumentException("a command is required");
        }
        var settings = new Settings(System.getenv());
        var kafka = new KafkaLoad(settings);
        var proxy = new ProxyProbe(settings.proxyManagement());
        var report = new Report(settings.resultsDirectory());
        switch (arguments[0]) {
            case "plan" -> report.text(new LoadPlan(settings).toMarkdown());
            case "wait-live" -> proxy.awaitLive(PROXY_START_PATIENCE);
            case "batch" -> new BatchLatencyScenario(settings, kafka, proxy, report).run();
            case "lag-backlog" -> new LaggingScenario(settings, kafka, proxy, report).writeBacklog();
            case "lag-consume" -> new LaggingScenario(settings, kafka, proxy, report).consume(Integer.parseInt(arguments[1]));
            case "steady" -> new SteadyScenario(settings, kafka, proxy, report).run();
            case "first-use" -> new FirstUseScenario(settings, kafka, report).run(Integer.parseInt(arguments[1]));
            case "shutdown-load" -> new ShutdownScenario(settings, kafka, report).run();
            case "heap-report" -> new ProxyLogReport(report)
                    .heap(arguments[1], Path.of(arguments[2]), arguments[3], arguments[4], arguments[5], arguments[6]);
            case "lifecycle-report" -> new ProxyLogReport(report)
                    .lifecycle(arguments[1], Path.of(arguments[2]), arguments[3], arguments[4]);
            default -> throw new IllegalArgumentException("unknown command " + arguments[0]);
        }
    }
}
