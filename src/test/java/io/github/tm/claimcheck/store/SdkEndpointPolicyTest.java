/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import software.amazon.awssdk.awscore.AwsClient;
import software.amazon.awssdk.awscore.AwsServiceClientConfiguration;
import software.amazon.awssdk.services.s3.S3ServiceClientConfiguration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SdkEndpointPolicyTest {

    private static final String SECRET_MARKER = "should-not-appear";
    private static final long PATIENCE_SECONDS = 30;
    private static final URI PLAINTEXT = URI.create("http://sdk-endpoint.example.invalid/?token=" + SECRET_MARKER);
    private static final URI TLS = URI.create("https://sdk-endpoint.example.invalid");

    private final AtomicLong now = new AtomicLong();
    private final List<String> reports = new CopyOnWriteArrayList<>();
    private final SdkEndpointPolicy policy = new SdkEndpointPolicy(false, now::get, reports::add);

    @Test
    void aClientWhoseEndpointCannotBeReadIsClosed() {
        var client = new FakeClient(() -> {
            throw new IllegalArgumentException("unusable endpoint " + SECRET_MARKER);
        });

        var failure = assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.S3, () -> client));

        assertEquals(1, client.closes.get());
        assertFalse(rendered(failure).contains(SECRET_MARKER), "the SDK's own message must not be kept");
    }

    @Test
    void aClientThatCannotBeBuiltIsNotBlamedOnTheEndpointAlone() {
        var failure = assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.S3, () -> {
                    throw new IllegalArgumentException("not a defaults mode " + SECRET_MARKER);
                }));

        assertTrue(failure.getMessage().contains("Any AWS SDK setting can cause this"),
                "the operator must not be sent to look at the endpoint only: " + failure.getMessage());
        assertTrue(failure.getMessage().contains("AWS_ENDPOINT_URL_S3"), "an endpoint is still a likely cause");
        assertFalse(rendered(failure).contains(SECRET_MARKER), "the SDK's own message must not be kept");
    }

    @Test
    void aRefusedCredentialRequestIsNotBlamedOnTheStsSettingsAlone() {
        var failure = assertThrows(IllegalStateException.class, () -> policy.requireAllowedRequest("http"));

        assertTrue(failure.getMessage().contains("AWS_ENDPOINT_URL_STS"), "STS is what the chain usually calls");
        assertTrue(failure.getMessage().contains("another AWS service"),
                "the operator must not be sent to look at STS only: " + failure.getMessage());
    }

    @Test
    void aFailingCloseDoesNotReplaceTheRedactedFailure() {
        var client = new FakeClient(() -> PLAINTEXT) {
            @Override
            public void close() {
                throw new IllegalStateException(SECRET_MARKER);
            }
        };

        var failure = assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.S3, () -> client));

        assertTrue(failure.getMessage().contains("allowPlaintextEndpoint"));
        assertFalse(rendered(failure).contains(SECRET_MARKER));
    }

    @Test
    void aRejectionIsReportedOncePerBackoff() {
        var client = new FakeClient(() -> PLAINTEXT);
        var first = assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.STS, () -> client));
        now.addAndGet(SdkEndpointPolicy.REJECTION_BACKOFF.toNanos() - 1);
        assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.STS, () -> client));
        assertEquals(List.of(first.getMessage()), reports);
        now.addAndGet(1);

        assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.STS, () -> client));

        assertEquals(2, reports.size());
        assertEquals(3, client.closes.get());
        assertTrue(first.getMessage().contains("AWS_ENDPOINT_URL_STS"), "the operator must learn where to look");
        assertFalse(first.getMessage().contains("example.invalid"), "the endpoint must not reach a log");
    }

    @Test
    void aBuildIsJudgedByItsOwnEndpointHoweverRecentTheLastRejection() {
        assertThrows(IllegalStateException.class, () -> policy.requireAllowedRequest("http"));
        var usable = new FakeClient(() -> TLS);

        var built = policy.build(SdkEndpointPolicy.Service.S3, () -> usable);

        assertSame(usable, built);
        assertEquals(0, usable.closes.get());
    }

    @Test
    void allowingPlaintextIsAnnouncedWhetherOrNotAnyEndpointUsesItYet() {
        var warnings = new ArrayList<String>();

        policy.warnIfPlaintextIsAllowed(warnings::add);
        assertTrue(warnings.isEmpty(), "there is nothing to announce while plaintext is refused");
        new SdkEndpointPolicy(true, now::get, reports::add).warnIfPlaintextIsAllowed(warnings::add);

        assertEquals(1, warnings.size());
        assertTrue(warnings.getFirst().contains("allowPlaintextEndpoint is true"));
    }

    @Test
    void buildsRejectedAtTheSameTimeAreReportedOnce() {
        var bothBuilding = new CyclicBarrier(2);
        Supplier<FakeClient> build = () -> {
            await(bothBuilding);
            return new FakeClient(() -> PLAINTEXT);
        };
        Runnable rejected = () -> assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.S3, build));

        CompletableFuture.allOf(CompletableFuture.runAsync(rejected), CompletableFuture.runAsync(rejected))
                .orTimeout(PATIENCE_SECONDS, TimeUnit.SECONDS)
                .join();

        assertEquals(1, reports.size());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 65536, 99999})
    void aPortOutsideTheTcpRangeIsRejected(int port) {
        var client = new FakeClient(() -> URI.create("https://sdk-endpoint.example.invalid:" + port));

        assertThrows(IllegalStateException.class,
                () -> policy.build(SdkEndpointPolicy.Service.S3, () -> client));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 443, 65535})
    void aPortInTheTcpRangeIsAccepted(int port) {
        var client = new FakeClient(() -> URI.create("https://sdk-endpoint.example.invalid:" + port));

        assertSame(client, policy.build(SdkEndpointPolicy.Service.S3, () -> client));
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(PATIENCE_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("the other build did not arrive", e);
        }
    }

    private static String rendered(Throwable failure) {
        var text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    private static class FakeClient implements AwsClient {

        private final Supplier<URI> endpoint;
        final AtomicInteger closes = new AtomicInteger();

        FakeClient(Supplier<URI> endpoint) {
            this.endpoint = endpoint;
        }

        @Override
        public AwsServiceClientConfiguration serviceClientConfiguration() {
            return S3ServiceClientConfiguration.builder().endpointOverride(endpoint.get()).build();
        }

        @Override
        public String serviceName() {
            return "fake";
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }
}
