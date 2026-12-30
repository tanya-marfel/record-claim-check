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
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks against a loopback stub that the SDK abandons a call when the caller's timeout runs out,
 * although the client itself would wait far longer.
 */
class S3StoreCallTimeoutTest {

    private static final StorageTarget ORDERS = TestTargets.ORDERS;
    private static final String OBJECT_KEY = "orders.large/0f1e2d3c";
    private static final long MAX_BYTES = 1024;
    private static final Duration CALLER_TIMEOUT = Duration.ofMillis(500);
    private static final Duration WELL_BEFORE_THE_CLIENT_GIVES_UP = Duration.ofSeconds(5);
    private static final AwsBasicCredentials CREDENTIALS =
            AwsBasicCredentials.create("test-access-key", "test-secret-key");

    private final CountDownLatch testOver = new CountDownLatch(1);

    private HttpServer server;
    private ExecutorService serverThreads;
    private S3AsyncClient client;
    private S3Store store;

    @BeforeEach
    void startStubS3() throws IOException {
        serverThreads = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(serverThreads);
        server.createContext("/", this::stall);
        server.start();
        client = stubClient();
        store = new S3Store(clientsOf(client));
    }

    @AfterEach
    void stopStubS3() {
        testOver.countDown();
        store.close();
        client.close();
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    void anUploadThatGetsNoAnswerEndsWithTheCallersTimeout() {
        assertTimesOut(store.put(ORDERS, OBJECT_KEY, new byte[] { 1 }, CALLER_TIMEOUT));
    }

    @Test
    void aDownloadWhoseBodyStopsArrivingEndsWithTheCallersTimeout() {
        assertTimesOut(store.get(ORDERS, OBJECT_KEY, MAX_BYTES, CALLER_TIMEOUT));
    }

    private static void assertTimesOut(CompletionStage<?> call) {
        var failure = assertThrows(ExecutionException.class, () -> call.toCompletableFuture()
                .get(WELL_BEFORE_THE_CLIENT_GIVES_UP.toSeconds(), TimeUnit.SECONDS));
        var cause = assertInstanceOf(ObjectStoreException.class, failure.getCause());
        assertEquals(Reason.TIMEOUT, cause.reason());
    }

    private void stall(HttpExchange exchange) throws IOException {
        exchange.getRequestBody().readAllBytes();
        if ("GET".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(200, MAX_BYTES);
            exchange.getResponseBody().write(1);
            exchange.getResponseBody().flush();
        }
        try {
            testOver.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        exchange.close();
    }

    private S3AsyncClient stubClient() {
        return S3AsyncClient.builder()
                .region(Region.of(ORDERS.region()))
                .endpointOverride(URI.create("http://" + server.getAddress().getHostString()
                        + ":" + server.getAddress().getPort()))
                .credentialsProvider(StaticCredentialsProvider.create(CREDENTIALS))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .overrideConfiguration(override -> override
                        .apiCallTimeout(Duration.ofSeconds(30))
                        .retryStrategy(retry -> retry.maxAttempts(1)))
                .build();
    }

    private static S3ClientSupplier clientsOf(S3AsyncClient client) {
        return new S3ClientSupplier() {
            @Override
            public S3AsyncClient clientFor(StorageTarget target) {
                return client;
            }

            @Override
            public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
                return StaticCredentialsProvider.create(CREDENTIALS);
            }

            @Override
            public void close() {
            }
        };
    }
}
