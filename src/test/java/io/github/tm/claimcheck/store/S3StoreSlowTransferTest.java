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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks, with the client that {@link S3Clients} builds, that a single transfer may use all of the
 * time its caller gives it. A loopback server stands in for a slow S3, and static credentials stand
 * in for the assumed role.
 */
class S3StoreSlowTransferTest {

    private static final Duration TRANSFER_TIME = Duration.ofSeconds(11);
    private static final Duration CALLER_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration WELL_AFTER_THE_CALLER_TIMEOUT = CALLER_TIMEOUT.multipliedBy(2);
    private static final StorageTarget ORDERS = TestTargets.ORDERS;
    private static final String OBJECT_KEY = "orders.large/0f1e2d3c";
    private static final byte[] VALUE = "a claim-checked value".getBytes(StandardCharsets.UTF_8);
    private static final StaticCredentialsProvider CREDENTIALS = StaticCredentialsProvider.create(
            AwsBasicCredentials.create("test-access-key", "test-secret-key"));

    private final AtomicInteger requestsReceived = new AtomicInteger();

    private HttpServer server;
    private ExecutorService serverThreads;
    private S3Store store;

    @BeforeEach
    void startSlowStubS3() throws IOException {
        serverThreads = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(serverThreads);
        server.createContext("/", this::answerSlowly);
        server.start();
        store = new S3Store(productionClientsOfTheStub());
    }

    @AfterEach
    void stopSlowStubS3() {
        store.close();
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void aTransferLongerThanTenSecondsCompletesWithinTheCallersTimeout(S3Operation operation) {
        assertCompletes(start(operation));

        assertSentOnce();
    }

    private CompletionStage<?> start(S3Operation operation) {
        return switch (operation) {
            case PUT -> store.put(ORDERS, OBJECT_KEY, VALUE, CALLER_TIMEOUT);
            case GET -> store.get(ORDERS, OBJECT_KEY, VALUE.length, CALLER_TIMEOUT)
                    .thenAccept(restored -> assertArrayEquals(VALUE, restored));
        };
    }

    private static void assertCompletes(CompletionStage<?> call) {
        assertDoesNotThrow(() -> call.toCompletableFuture()
                .get(WELL_AFTER_THE_CALLER_TIMEOUT.toSeconds(), TimeUnit.SECONDS));
    }

    private void assertSentOnce() {
        assertEquals(1, requestsReceived.get());
    }

    private void answerSlowly(HttpExchange exchange) throws IOException {
        requestsReceived.incrementAndGet();
        try (exchange) {
            exchange.getRequestBody().readAllBytes();
            if ("GET".equals(exchange.getRequestMethod())) {
                sendValueSlowly(exchange);
            } else {
                acceptUploadSlowly(exchange);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sendValueSlowly(HttpExchange exchange) throws IOException, InterruptedException {
        exchange.sendResponseHeaders(HttpStatusCode.OK, VALUE.length);
        var body = exchange.getResponseBody();
        body.write(VALUE, 0, 1);
        body.flush();
        Thread.sleep(TRANSFER_TIME);
        body.write(VALUE, 1, VALUE.length - 1);
    }

    private static void acceptUploadSlowly(HttpExchange exchange) throws IOException, InterruptedException {
        Thread.sleep(TRANSFER_TIME);
        exchange.getResponseHeaders().add("ETag", "\"0f1e2d3c\"");
        exchange.sendResponseHeaders(HttpStatusCode.OK, -1);
    }

    private S3ClientSupplier productionClientsOfTheStub() {
        var endpoint = "http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort();
        var clients = new S3Clients(new S3ObjectStoreConfig(endpoint, true, true), CREDENTIALS);
        return withoutAssumingARole(clients);
    }

    private static S3ClientSupplier withoutAssumingARole(S3Clients clients) {
        return new S3ClientSupplier() {
            @Override
            public S3AsyncClient clientFor(StorageTarget target) {
                return clients.clientFor(target);
            }

            @Override
            public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
                return CREDENTIALS;
            }

            @Override
            public void close() {
                clients.close();
            }
        };
    }
}
