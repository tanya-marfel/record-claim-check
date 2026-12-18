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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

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
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;

import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Checks that a call returns before its credentials do (ADR 0007).
 *
 * <p>The SDK reads the credential provider's name into the user agent on the thread that calls
 * the client, and joins the identity future to do it. Handing it a provider that has yet to
 * resolve therefore blocks that thread, which on this path is a proxy event loop, for as long as
 * the resolution takes: a queued resolution or an STS refresh, with a warm client and nothing else
 * wrong. Moving credential resolution to its own executor does not help by itself, because the
 * caller is made to wait for it anyway.
 *
 * <p>Credentials here are released only after the call has returned, so a call that waits for them
 * deadlocks and fails this test rather than merely running slowly. Nothing reaches AWS or the
 * network beyond the loopback interface, and the credentials below are nonfunctional placeholders
 * the stub never checks.
 */
class S3StoreCredentialBlockingTest {

    private static final StorageTarget ORDERS = TestTargets.ORDERS;
    private static final String OBJECT_KEY = "orders.large/0f1e2d3c";
    private static final byte[] VALUE = "a claim-checked value".getBytes(StandardCharsets.UTF_8);
    private static final long MAX_BYTES = 1024 * 1024;

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private HttpServer server;
    private ExecutorService serverThreads;
    private HeldCredentials credentials;
    private S3AsyncClient client;

    @BeforeEach
    void startStubS3() throws IOException {
        credentials = new HeldCredentials();
        serverThreads = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(serverThreads);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            if ("GET".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(HttpStatusCode.OK, VALUE.length);
                exchange.getResponseBody().write(VALUE);
            }
            else {
                exchange.getResponseHeaders().add("ETag", "\"0f1e2d3c\"");
                exchange.sendResponseHeaders(HttpStatusCode.OK, -1);
            }
            exchange.close();
        });
        server.start();
        client = stubClient();
    }

    @AfterEach
    void stopStubS3() {
        credentials.release();
        client.close();
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    void putReturnsBeforeItsCredentialsDo() {
        assertReturnsBeforeCredentials(store -> store.put(ORDERS, OBJECT_KEY, VALUE));
    }

    @Test
    void getReturnsBeforeItsCredentialsDo() {
        assertReturnsBeforeCredentials(store -> store.get(ORDERS, OBJECT_KEY, MAX_BYTES));
    }

    @Test
    void aDownloadStillArrivesOnceItsCredentialsDo() throws Exception {
        try (var store = new S3Store(new HeldClients())) {
            var restored = stageReturnedBeforeCredentials(store, s -> s.get(ORDERS, OBJECT_KEY, MAX_BYTES));

            credentials.release();

            assertArrayEquals(VALUE, restored.toCompletableFuture().get(PATIENCE.toSeconds(), TimeUnit.SECONDS));
        }
    }

    /**
     * Requires {@code operation} to hand back its stage while the credentials are still
     * unresolved, and returns that stage. The call runs on a thread of its own so that a version
     * that waits for its credentials parks that thread instead of the test's: the wait is bounded
     * and reported as a failure rather than left to deadlock, and the credentials are released on
     * that path so the parked call can unwind and the store can close.
     */
    private <T> CompletionStage<T> stageReturnedBeforeCredentials(
            S3Store store, Function<S3Store, CompletionStage<T>> operation
    ) {
        var returned = new CountDownLatch(1);
        var stage = new AtomicReference<CompletionStage<T>>();
        var thrown = new AtomicReference<Throwable>();
        var caller = new Thread(() -> {
            try {
                stage.set(operation.apply(store));
            }
            catch (Throwable t) {
                thrown.set(t);
            }
            finally {
                returned.countDown();
            }
        });
        caller.setDaemon(true);
        caller.start();

        if (!await(returned)) {
            credentials.release();
            return fail("the call did not return while its credentials were unresolved, "
                    + "so it would block an event loop");
        }
        if (thrown.get() != null) {
            throw new AssertionError("the operation threw instead of returning a stage", thrown.get());
        }
        return stage.get();
    }

    private <T> void assertReturnsBeforeCredentials(Function<S3Store, CompletionStage<T>> operation) {
        try (var store = new S3Store(new HeldClients())) {
            var stage = stageReturnedBeforeCredentials(store, operation);

            assertFalse(stage.toCompletableFuture().isDone(),
                    "the operation cannot have finished before its credentials were resolved");

            credentials.release();
            stage.toCompletableFuture().join();
        }
    }

    private boolean await(CountDownLatch latch) {
        try {
            return latch.await(PATIENCE.toSeconds(), TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private S3AsyncClient stubClient() {
        return S3AsyncClient.builder()
                .region(Region.of(ORDERS.region()))
                .endpointOverride(URI.create("http://" + server.getAddress().getHostString()
                        + ":" + server.getAddress().getPort()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test-access-key", "test-secret-key")))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(PATIENCE)
                        .retryStrategy(retry -> retry.maxAttempts(1))
                        .build())
                .build();
    }

    /**
     * Supplies a warm client and credentials that have not arrived, which is a queued resolution
     * or an STS refresh in production.
     */
    private final class HeldClients implements S3ClientSupplier {

        @Override
        public S3AsyncClient clientFor(StorageTarget target) {
            return client;
        }

        @Override
        public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
            return credentials;
        }

        @Override
        public void close() {
        }
    }

    private static final class HeldCredentials implements IdentityProvider<AwsCredentialsIdentity> {

        private final CompletableFuture<AwsCredentialsIdentity> resolution = new CompletableFuture<>();

        @Override
        public Class<AwsCredentialsIdentity> identityType() {
            return AwsCredentialsIdentity.class;
        }

        @Override
        public CompletableFuture<? extends AwsCredentialsIdentity> resolveIdentity(ResolveIdentityRequest request) {
            return resolution;
        }

        private void release() {
            resolution.complete(AwsBasicCredentials.create("test-access-key", "test-secret-key"));
        }
    }
}
