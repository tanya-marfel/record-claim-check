/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that the client's call timeout covers the response body, not only its headers (ADR 0007).
 *
 * <p>A loopback server answers {@code GetObject} with a declared length, sends a few bytes, and
 * then stops sending. Nothing here reaches AWS or the network beyond the loopback interface, and
 * the credentials below are nonfunctional placeholders the stub never checks.
 */
class S3DownloadDeadlineTest {

    private static final String BUCKET = "example-claim-checks-orders";
    private static final String OBJECT_KEY = "orders.large/0f1e2d3c";
    private static final long MAX_BYTES = 1024 * 1024;

    /** How much of the body the stub sends before it stalls. */
    private static final int BYTES_BEFORE_STALL = 16;

    /** Declared in the response, far more than the stub actually sends. */
    private static final long DECLARED_LENGTH = 64 * 1024;

    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(2);

    /** Generous next to {@link #CALL_TIMEOUT}: the point is that the call ends on its own. */
    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private static final ObjectStoreException TOO_LARGE =
            new ObjectStoreException(Reason.OTHER, "stored object exceeds maxBytes");

    private HttpServer server;
    private ExecutorService serverThreads;
    private CountDownLatch stopStalling;

    @BeforeEach
    void startStallingServer() throws IOException {
        stopStalling = new CountDownLatch(1);
        serverThreads = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(serverThreads);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(HttpStatusCode.OK, DECLARED_LENGTH);
            try (var body = exchange.getResponseBody()) {
                body.write(new byte[BYTES_BEFORE_STALL]);
                body.flush();
                stopStalling.await(PATIENCE.toSeconds(), TimeUnit.SECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
    }

    @AfterEach
    void stopStallingServer() {
        stopStalling.countDown();
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    void aStalledBodyIsAbandonedWhenTheCallTimeoutExpires() {
        try (var client = stubClient()) {
            var started = System.nanoTime();

            var result = client.getObject(
                    getObject(), new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE));
            var failure = assertThrows(CompletionException.class, result::join);
            var elapsed = Duration.ofNanos(System.nanoTime() - started);

            assertEquals(Reason.TIMEOUT, S3Failures.classify(failure.getCause()),
                    "a body that stops arriving ends the call on the configured budget");
            assertTrue(elapsed.compareTo(PATIENCE) < 0,
                    "the call ended after " + elapsed + ", so it was not the stub that released it");
        }
    }

    /**
     * Documents the SDK behaviour this transformer exists to avoid: {@code toPublisher()} hands
     * back a completed future while the body is still stalled, which stops the SDK's call timers
     * at the response headers. If a future SDK version changes that, this test says so.
     */
    @Test
    void theSdkPublisherTransformerCompletesWhileTheBodyIsStillStalled() throws Exception {
        try (var client = stubClient()) {
            var result = client.getObject(getObject(), AsyncResponseTransformer.toPublisher());

            var publisher = result.get(PATIENCE.toSeconds(), TimeUnit.SECONDS);

            assertNotNull(publisher.response(),
                    "the future completed at the response headers, with the body still in flight");
            assertEquals(DECLARED_LENGTH, publisher.response().contentLength());
        }
    }

    private GetObjectRequest getObject() {
        return GetObjectRequest.builder().bucket(BUCKET).key(OBJECT_KEY).build();
    }

    private S3AsyncClient stubClient() {
        return S3AsyncClient.builder()
                .region(Region.US_EAST_1)
                .endpointOverride(URI.create(
                        "http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test-access-key", "test-secret-key")))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(CALL_TIMEOUT)
                        .apiCallAttemptTimeout(CALL_TIMEOUT)
                        .retryStrategy(retry -> retry.maxAttempts(1))
                        .build())
                .build();
    }
}
