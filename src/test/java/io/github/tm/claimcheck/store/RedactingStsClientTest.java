/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.ConnectException;

import org.junit.jupiter.api.Test;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.StsException;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The SDK logs an exception that escapes a background credential refresh itself, at WARN, with the
 * throwable attached. These tests therefore assert on the failure as a log would render it, stack
 * trace and causes included, rather than on its message alone.
 */
class RedactingStsClientTest {

    private static final String PROXY_ROLE_ARN = "arn:aws:iam::111122223333:role/claim-check-proxy";
    private static final String TEAM_ROLE_ARN = "arn:aws:iam::444455556666:role/claim-check-orders";
    private static final String STS_ENDPOINT = "https://sts.internal.example.com";
    private static final String SESSION_NAME = "claim-check-orders";
    private static final String REQUEST_ID = "a1b2c3d4-0000-0000-0000-000000000000";

    private static final String DENIAL_TEXT = "User: " + PROXY_ROLE_ARN
            + " is not authorized to perform: sts:AssumeRole on resource: " + TEAM_ROLE_ARN;

    private static final String CONNECT_TEXT = "Unable to execute HTTP request: Connect to "
            + STS_ENDPOINT + " failed";

    @Test
    void passesASuccessfulAssumeRoleThrough() {
        var response = AssumeRoleResponse.builder().build();
        var delegate = new RecordingStsClient(response);
        var request = assumeOrdersRole();

        var returned = new RedactingStsClient(delegate, SESSION_NAME).assumeRole(request);

        assertSame(response, returned);
        assertSame(request, delegate.received, "the request reaches STS unchanged");
    }

    @Test
    void aDenialNamesNeitherTheProxyIdentityNorTheRoleItTriedToAssume() {
        var thrown = assertThrows(
                ObjectStoreException.class, () -> failingWith(deniedBySts()).assumeRole(assumeOrdersRole()));

        var rendered = rendered(thrown);
        assertFalse(rendered.contains(PROXY_ROLE_ARN), "the proxy identity must not reach a log");
        assertFalse(rendered.contains(TEAM_ROLE_ARN), "the role the call tried to assume must not reach a log");
        assertFalse(rendered.contains(DENIAL_TEXT), "the message STS returned must not reach a log");
    }

    @Test
    void aConnectionFailureDoesNotNameTheEndpointItCouldNotReach() {
        var thrown = assertThrows(
                ObjectStoreException.class, () -> failingWith(couldNotConnect()).assumeRole(assumeOrdersRole()));

        var rendered = rendered(thrown);
        assertFalse(rendered.contains(STS_ENDPOINT), "the configured endpoint must not reach a log");
        assertFalse(rendered.contains(CONNECT_TEXT), "the SDK's message quotes the endpoint it was given");
    }

    @Test
    void aRedactedDenialStillSaysWhatWentWrong() {
        var thrown = assertThrows(
                ObjectStoreException.class, () -> failingWith(deniedBySts()).assumeRole(assumeOrdersRole()));

        var rendered = rendered(thrown);
        assertEquals(Reason.ACCESS_DENIED, thrown.reason());
        assertTrue(rendered.contains("StsException"), "the failure's type says what kind of failure it was");
        assertTrue(rendered.contains("AccessDenied"), "the service's error code is a fixed token, not free text");
        assertTrue(rendered.contains(REQUEST_ID), "the request id is what AWS support is given");
        assertTrue(rendered.contains(SESSION_NAME), "the session says which mapping could not assume its role");
    }

    @Test
    void aConnectionFailureStaysRetriable() {
        var thrown = assertThrows(
                ObjectStoreException.class, () -> failingWith(couldNotConnect()).assumeRole(assumeOrdersRole()));

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, thrown.reason(),
                "an unreachable STS is load or an outage, not a verdict on the request");
        assertTrue(rendered(thrown).contains("ConnectException"), "the cause's type survives redaction");
    }

    /**
     * Drives the failure through the real credentials provider, which is what a refresh does, so
     * that whatever the SDK wraps around the failure is covered too.
     */
    @Test
    void aFailedRefreshReportsNothingTheStsCallWasGiven() {
        try (var provider = StsAssumeRoleCredentialsProvider.builder()
                .stsClient(failingWith(deniedBySts()))
                .refreshRequest(assumeOrdersRole())
                .build()) {

            var thrown = assertThrows(RuntimeException.class, provider::resolveCredentials);

            var rendered = rendered(thrown);
            assertFalse(rendered.contains(PROXY_ROLE_ARN), "the proxy identity must not reach a log");
            assertFalse(rendered.contains(TEAM_ROLE_ARN), "the role the refresh tried to assume must not reach a log");
            assertFalse(rendered.contains(DENIAL_TEXT), "the message STS returned must not reach a log");
            assertEquals(Reason.ACCESS_DENIED, S3Failures.classify(thrown),
                    "a request waiting on a failed refresh still learns it was denied");
        }
    }

    @Test
    void closingDoesNotCloseTheStsClientTheRegionShares() {
        var delegate = new RecordingStsClient(AssumeRoleResponse.builder().build());

        new RedactingStsClient(delegate, SESSION_NAME).close();

        assertFalse(delegate.closed, "the region closes its STS client after the providers that refresh through it");
    }

    @Test
    void namesOnlyTheSession() {
        var described = new RedactingStsClient(new RecordingStsClient(null), SESSION_NAME).toString();

        assertEquals("RedactingStsClient[session=" + SESSION_NAME + "]", described);
    }

    private static RedactingStsClient failingWith(RuntimeException failure) {
        return new RedactingStsClient(new FailingStsClient(failure), SESSION_NAME);
    }

    private static AssumeRoleRequest assumeOrdersRole() {
        return AssumeRoleRequest.builder()
                .roleArn(TEAM_ROLE_ARN)
                .roleSessionName(SESSION_NAME)
                .build();
    }

    private static StsException deniedBySts() {
        return (StsException) StsException.builder()
                .message(DENIAL_TEXT)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode("AccessDenied")
                        .errorMessage(DENIAL_TEXT)
                        .serviceName("Sts")
                        .build())
                .statusCode(403)
                .requestId(REQUEST_ID)
                .build();
    }

    private static SdkClientException couldNotConnect() {
        return SdkClientException.builder()
                .message(CONNECT_TEXT)
                .cause(new ConnectException("Connection refused to " + STS_ENDPOINT))
                .build();
    }

    /**
     * Renders {@code failure} the way a log does when a throwable is attached to it, so that an
     * assertion covers the messages of its causes and not only its own.
     */
    private static String rendered(Throwable failure) {
        var text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    private record FailingStsClient(RuntimeException failure) implements StsClient {

        @Override
        public AssumeRoleResponse assumeRole(AssumeRoleRequest request) {
            throw failure;
        }

        @Override
        public String serviceName() {
            return "sts";
        }

        @Override
        public void close() {
        }
    }

    private static final class RecordingStsClient implements StsClient {

        private final AssumeRoleResponse response;
        private AssumeRoleRequest received;
        private boolean closed;

        private RecordingStsClient(AssumeRoleResponse response) {
            this.response = response;
        }

        @Override
        public AssumeRoleResponse assumeRole(AssumeRoleRequest request) {
            received = request;
            return response;
        }

        @Override
        public String serviceName() {
            return "sts";
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
