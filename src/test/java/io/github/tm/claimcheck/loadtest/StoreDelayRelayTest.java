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
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpServer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class StoreDelayRelayTest {

    private static final Duration DELAY = Duration.ofMillis(250);
    private static final int LARGE_BODY_BYTES = 4 * 1024 * 1024;

    private final List<Duration> pauses = new CopyOnWriteArrayList<>();
    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    private HttpServer store;
    private StoreDelayRelay relay;

    @BeforeEach
    void startAnEchoingStoreBehindTheRelay() throws IOException {
        store = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        store.createContext("/", exchange -> {
            var body = exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, body.length == 0 ? -1 : body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        store.start();
        relay = new StoreDelayRelay(0, store.getAddress(), DELAY, pauses::add);
        Thread.ofVirtual().start(relay::serve);
    }

    @AfterEach
    void stop() throws IOException {
        client.close();
        relay.close();
        store.stop(0);
    }

    @Test
    void eachRequestOnAConnectionIsHeldBackOnce() throws Exception {
        upload(bytes(10), false);
        upload(bytes(10), false);

        assertEquals(List.of(DELAY, DELAY), pauses);
    }

    @Test
    void aBodyOfManyChunksPassesUnchangedAndIsHeldBackOnce() throws Exception {
        var body = bytes(LARGE_BODY_BYTES);

        var answer = upload(body, false);

        assertArrayEquals(body, answer);
        assertEquals(List.of(DELAY), pauses);
    }

    @Test
    void theInterimAnswerToAnUploadThatExpectsToContinueIsNotHeldBack() throws Exception {
        var body = bytes(LARGE_BODY_BYTES);

        var answer = upload(body, true);

        assertArrayEquals(body, answer);
        assertEquals(List.of(DELAY), pauses);
    }

    private byte[] upload(byte[] body, boolean expectContinue) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + relay.port() + "/bucket/key"))
                .expectContinue(expectContinue)
                .timeout(Duration.ofSeconds(30))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(200, response.statusCode());
        return response.body();
    }

    private static byte[] bytes(int length) {
        var bytes = new byte[length];
        new Random(length).nextBytes(bytes);
        return bytes;
    }
}
