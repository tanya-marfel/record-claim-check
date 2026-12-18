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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks how a download ends when the body stops early or the client is evicted under it
 * (ADR 0004, ADR 0007).
 *
 * <p>Eviction closes a client that may have operations in flight, which the design accepts on the
 * grounds that those operations fail retriably. That holds only if a half-received body is
 * reported as a failure. Were it completed with the bytes that did arrive, the restore path would
 * compare a truncated value against the envelope's digest and answer the consumer
 * {@code CORRUPT_MESSAGE}, disowning a record that is intact in the bucket: eviction would cost
 * correctness rather than throughput.
 *
 * <p>The SDK raises both cases as a failure of the call rather than as a body that simply ended,
 * and {@link BoundedBytesTransformer#exceptionOccurred} turns that into a failed result. Both
 * tests here fail if it completes the result with the bytes that had arrived instead.
 *
 * <p>A loopback server stands in for S3. Nothing here reaches AWS or the network beyond the
 * loopback interface, and the credentials below are nonfunctional placeholders the stub never
 * checks.
 */
class S3DownloadInterruptionTest {

    private static final String BUCKET = "example-claim-checks-orders";
    private static final String OBJECT_KEY = "orders.large/0f1e2d3c";
    private static final long MAX_BYTES = 1024 * 1024;

    /** Declared in the response, far more than the stub sends before it stops. */
    private static final int DECLARED_LENGTH = 64 * 1024;

    private static final int BYTES_BEFORE_STOP = 1024;

    /** Generous, so a download that ends does so because it was interrupted, not timed out. */
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);

    private static final Duration PATIENCE = Duration.ofSeconds(20);

    private static final ObjectStoreException TOO_LARGE =
            new ObjectStoreException(Reason.OTHER, "stored object exceeds maxBytes");

    private HttpServer server;
    private ExecutorService serverThreads;
    private CountDownLatch bodyStarted;
    private CountDownLatch releaseServer;

    /** Whether the stub closes the connection after a partial body or holds it open. */
    private volatile boolean closeAfterPartialBody;

    @BeforeEach
    void startStubS3() throws IOException {
        bodyStarted = new CountDownLatch(1);
        releaseServer = new CountDownLatch(1);
        serverThreads = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(serverThreads);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(HttpStatusCode.OK, DECLARED_LENGTH);
            var body = exchange.getResponseBody();
            body.write(new byte[BYTES_BEFORE_STOP]);
            body.flush();
            bodyStarted.countDown();
            if (!closeAfterPartialBody) {
                await(releaseServer);
            }
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stopStubS3() {
        releaseServer.countDown();
        server.stop(0);
        serverThreads.shutdownNow();
    }

    @Test
    void aBodyThatStopsShortIsFailedRatherThanReturnedTruncated() {
        closeAfterPartialBody = true;
        try (var client = stubClient()) {
            var download = client.getObject(getObject(), boundedBody());

            var reason = reasonFor(download);

            assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, reason,
                    "a connection that ends mid-body is transport, so the fetch may be retried");
            assertNotEquals(Reason.NOT_FOUND, reason,
                    "NOT_FOUND would reach the consumer as CORRUPT_MESSAGE for a record that is intact");
        }
    }

    @Test
    void closingAClientWithADownloadInFlightFailsItRetriably() {
        var client = stubClient();
        try {
            var download = client.getObject(getObject(), boundedBody());
            await(bodyStarted);

            client.close();

            var reason = reasonFor(download);
            assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, reason,
                    "an evicted client's in-flight work must fail retriably, never hang or answer short");
        }
        finally {
            client.close();
        }
    }

    /**
     * Returns the reason {@code download} failed with, failing the test if it succeeded, which for
     * an interrupted body would mean a truncated value, or if it never finished at all.
     */
    private static Reason reasonFor(CompletableFuture<byte[]> download) {
        var thrown = assertThrows(ExecutionException.class,
                () -> download.get(PATIENCE.toSeconds(), TimeUnit.SECONDS),
                "an interrupted download must end as a failure, not as the bytes that did arrive");
        return S3Failures.classify(thrown.getCause());
    }

    private static BoundedBytesTransformer boundedBody() {
        return new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(PATIENCE.toSeconds(), TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private GetObjectRequest getObject() {
        return GetObjectRequest.builder().bucket(BUCKET).key(OBJECT_KEY).build();
    }

    private S3AsyncClient stubClient() {
        return S3AsyncClient.builder()
                .region(Region.EU_WEST_1)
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
    }
}
