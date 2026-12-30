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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks that the account id from a mapping's {@code roleArn} reaches S3 as the expected bucket
 * owner, on the wire rather than only on the request object (ADR 0009), and that the denial S3
 * answers an owner mismatch with is reported as a denial.
 *
 * <p>A loopback server stands in for S3 and records the header it was sent. LocalStack accepts any
 * account id, so the integration suite cannot show the header is sent at all; a fake client shows
 * only that the store set the field, not that the SDK put it on the request. Nothing here reaches
 * AWS or the network beyond the loopback interface, and the credentials below are nonfunctional
 * placeholders the stub never checks.
 */
class S3BucketOwnerTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final StorageTarget ORDERS = TestTargets.ORDERS;
    private static final String OBJECT_KEY = "orders.large/0f1e2d3c";
    private static final byte[] VALUE = "a claim-checked value".getBytes(StandardCharsets.UTF_8);
    private static final long MAX_BYTES = 1024 * 1024;

    private static final String OWNER_HEADER = "x-amz-expected-bucket-owner";

    /** What S3 answers a request whose expected bucket owner does not match the bucket's. */
    private static final String ACCESS_DENIED_BODY = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
            + "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";

    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(10);

    private final List<String> ownersSeen = Collections.synchronizedList(new ArrayList<>());

    private HttpServer server;
    private ExecutorService serverThreads;
    private volatile int status = HttpStatusCode.OK;

    @BeforeEach
    void startStubS3() throws IOException {
        serverThreads = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(serverThreads);
        server.createContext("/", exchange -> {
            ownersSeen.add(exchange.getRequestMethod() + " " + exchange.getRequestHeaders().getFirst(OWNER_HEADER));
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                if (status != HttpStatusCode.OK) {
                    respond(exchange, status, ACCESS_DENIED_BODY.getBytes(StandardCharsets.UTF_8));
                }
                else if ("GET".equals(exchange.getRequestMethod())) {
                    respond(exchange, HttpStatusCode.OK, VALUE);
                }
                else {
                    exchange.getResponseHeaders().add("ETag", "\"0f1e2d3c\"");
                    exchange.sendResponseHeaders(HttpStatusCode.OK, -1);
                }
            }
        });
        server.start();
    }

    private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, byte[] body)
            throws IOException {
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
    }

    @AfterEach
    void stopStubS3() {
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    void putSendsTheMappingsAccountAsTheExpectedBucketOwner() {
        try (var store = new S3Store(new StubClients())) {
            store.put(ORDERS, OBJECT_KEY, VALUE, TIMEOUT).toCompletableFuture().join();
        }

        assertEquals(List.of("PUT " + TestTargets.ORDERS_ACCOUNT_ID), ownersSeen,
                "a bucket that changed hands must refuse the upload rather than accept it");
    }

    @Test
    void getSendsTheMappingsAccountAsTheExpectedBucketOwner() {
        byte[] restored;
        try (var store = new S3Store(new StubClients())) {
            restored = store.get(ORDERS, OBJECT_KEY, MAX_BYTES, TIMEOUT).toCompletableFuture().join();
        }

        assertEquals(List.of("GET " + TestTargets.ORDERS_ACCOUNT_ID), ownersSeen);
        assertArrayEquals(VALUE, restored);
    }

    @Test
    void anOwnerMismatchIsReportedAsDeniedRatherThanAsAMissingObject() {
        status = HttpStatusCode.FORBIDDEN;
        try (var store = new S3Store(new StubClients())) {
            var failure = assertThrows(CompletionException.class,
                    () -> store.get(ORDERS, OBJECT_KEY, MAX_BYTES, TIMEOUT).toCompletableFuture().join());

            var denied = assertInstanceOf(ObjectStoreException.class, failure.getCause());
            assertEquals(Reason.ACCESS_DENIED, denied.reason(),
                    "NOT_FOUND would reach the consumer as CORRUPT_MESSAGE and disown a record that exists");
        }
    }

    /**
     * Supplies a client pointed at the stub, so the store builds its requests exactly as it does
     * against S3.
     */
    private final class StubClients implements S3ClientSupplier {

        private final S3AsyncClient client = S3AsyncClient.builder()
                .region(Region.of(ORDERS.region()))
                .endpointOverride(URI.create("http://" + server.getAddress().getHostString()
                        + ":" + server.getAddress().getPort()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test-access-key", "test-secret-key")))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(CALL_TIMEOUT)
                        .apiCallAttemptTimeout(CALL_TIMEOUT)
                        .retryStrategy(retry -> retry.maxAttempts(1))
                        .build())
                .build();

        @Override
        public S3AsyncClient clientFor(StorageTarget target) {
            return client;
        }

        @Override
        public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
            return StaticCredentialsProvider.create(
                    AwsBasicCredentials.create("test-access-key", "test-secret-key"));
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
