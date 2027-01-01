/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Reads the proxy's management endpoint. */
final class ProxyProbe {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final URI management;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();

    ProxyProbe(URI management) {
        this.management = management;
    }

    ProxyMetrics metrics() {
        try {
            return ProxyMetrics.parse(get("/metrics").body());
        } catch (IOException e) {
            throw new UncheckedIOException("the proxy's metrics could not be read", e);
        }
    }

    boolean isLive() {
        try {
            return get("/livez").statusCode() == 200;
        } catch (IOException e) {
            return false;
        }
    }

    void awaitLive(Duration patience) {
        long deadline = System.nanoTime() + patience.toNanos();
        while (!isLive()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("the proxy did not answer /livez within " + patience);
            }
            pause(Duration.ofMillis(200));
        }
    }

    static void pause(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    private HttpResponse<String> get(String path) throws IOException {
        var request = HttpRequest.newBuilder(management.resolve(path)).timeout(TIMEOUT).build();
        try {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
