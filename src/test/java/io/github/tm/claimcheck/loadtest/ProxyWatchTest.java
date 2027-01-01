/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.Queue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ProxyWatchTest {

    private final Queue<Integer> livenessAnswers = new ArrayDeque<>();

    private HttpServer management;

    @AfterEach
    void stopTheManagementEndpoint() {
        management.stop(0);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            200 200     | yes                     | true
            503 200     | yes                     | true
            200 503     | unknown: counters lost  | false
            503 503     | unknown: counters lost  | false
            503 503 503 | no: counters lost       | false
            """)
    void theVerdictFollowsTheChecksAndTheFinalProbe(String answers, String stayedUp, boolean countersReadable)
            throws IOException {
        var statuses = answers.split(" ");
        var watch = new ProxyWatch(proxyAnswering(statuses));
        for (int check = 1; check < statuses.length; check++) {
            watch.check();
        }

        var verdict = watch.conclude();

        assertEquals(new ProxyWatch.Verdict(stayedUp, countersReadable), verdict);
    }

    private ProxyProbe proxyAnswering(String... livenessStatuses) throws IOException {
        for (var status : livenessStatuses) {
            livenessAnswers.add(Integer.parseInt(status));
        }
        management = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        management.createContext("/livez", exchange -> answer(exchange, livenessAnswers.remove(), ""));
        management.createContext("/metrics", exchange -> answer(exchange, 200, "netty_allocator_memory_used 1\n"));
        management.start();
        return new ProxyProbe(URI.create("http://127.0.0.1:" + management.getAddress().getPort()));
    }

    private static void answer(HttpExchange exchange, int status, String body) throws IOException {
        var bytes = body.getBytes(UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}
