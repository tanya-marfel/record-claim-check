/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.io.Writer;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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
import static org.junit.jupiter.api.Assertions.assertTrue;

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
    private static final String START_OF_A_DOWNLOAD =
            "HTTP/1.1 200 OK\r\nContent-Length: " + MAX_BYTES + "\r\n\r\nx";
    private static final AwsBasicCredentials CREDENTIALS =
            AwsBasicCredentials.create("test-access-key", "test-secret-key");

    private final CountDownLatch connectionDropped = new CountDownLatch(1);

    private ServerSocket server;
    private ExecutorService serverThread;
    private S3AsyncClient client;
    private S3Store store;

    @BeforeEach
    void startStubS3() throws IOException, URISyntaxException {
        server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        serverThread = Executors.newSingleThreadExecutor();
        serverThread.submit(this::stallOneCall);
        client = stubClient();
        store = new S3Store(clientsOf(client));
    }

    @AfterEach
    void stopStubS3() throws IOException {
        store.close();
        client.close();
        server.close();
        serverThread.shutdownNow();
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void aStalledCallIsAbandonedAtTheCallersTimeout(S3Operation operation) throws InterruptedException {
        assertTimesOut(start(operation));

        assertConnectionDropped();
    }

    private CompletionStage<?> start(S3Operation operation) {
        return switch (operation) {
            case PUT -> store.put(ORDERS, OBJECT_KEY, new byte[] { 1 }, CALLER_TIMEOUT);
            case GET -> store.get(ORDERS, OBJECT_KEY, MAX_BYTES, CALLER_TIMEOUT);
        };
    }

    private static void assertTimesOut(CompletionStage<?> call) {
        var failure = assertThrows(ExecutionException.class, () -> call.toCompletableFuture()
                .get(WELL_BEFORE_THE_CLIENT_GIVES_UP.toSeconds(), TimeUnit.SECONDS));
        var cause = assertInstanceOf(ObjectStoreException.class, failure.getCause());
        assertEquals(Reason.TIMEOUT, cause.reason());
    }

    private void assertConnectionDropped() throws InterruptedException {
        assertTrue(connectionDropped.await(WELL_BEFORE_THE_CLIENT_GIVES_UP.toSeconds(), TimeUnit.SECONDS),
                "the call failed but its connection stayed open");
    }

    private Void stallOneCall() throws IOException {
        try (var connection = server.accept();
                var request = new BufferedReader(
                        new InputStreamReader(connection.getInputStream(), StandardCharsets.ISO_8859_1))) {
            var requestLine = request.readLine();
            skipHeaders(request);
            if (requestLine.startsWith("GET ")) {
                sendStartOfADownload(connection.getOutputStream());
            }
            readUntilDisconnected(request);
            connectionDropped.countDown();
        }
        return null;
    }

    private static void skipHeaders(BufferedReader request) throws IOException {
        var line = request.readLine();
        while (line != null && !line.isEmpty()) {
            line = request.readLine();
        }
    }

    private static void sendStartOfADownload(OutputStream response) throws IOException {
        response.write(START_OF_A_DOWNLOAD.getBytes(StandardCharsets.ISO_8859_1));
        response.flush();
    }

    private static void readUntilDisconnected(Reader request) {
        try {
            request.transferTo(Writer.nullWriter());
        } catch (IOException aResetIsADisconnectToo) {
        }
    }

    private URI stubEndpoint() throws URISyntaxException {
        var host = server.getInetAddress().getHostAddress();
        return new URI("http", null, host, server.getLocalPort(), null, null, null);
    }

    private S3AsyncClient stubClient() throws URISyntaxException {
        return S3AsyncClient.builder()
                .region(Region.of(ORDERS.region()))
                .endpointOverride(stubEndpoint())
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
