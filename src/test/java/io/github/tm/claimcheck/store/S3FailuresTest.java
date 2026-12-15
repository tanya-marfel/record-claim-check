/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.IOException;
import java.net.ConnectException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sts.model.StsException;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3FailuresTest {

    @Test
    void returnsAnAlreadyClassifiedFailureFoundDeeperInTheChain() {
        var shed = new ObjectStoreException(Reason.THROTTLED_OR_UNAVAILABLE, "resolver queue is full");
        var wrapped = sdkReportingCredentialFailure(new java.util.concurrent.CompletionException(shed));

        var mapped = S3Failures.toObjectStoreException("get", TARGET, wrapped);

        assertSame(shed, mapped, "an already-classified failure keeps its reason and message");
    }

    @Test
    void classifiesShedWorkAsThrottledRatherThanUnknown() {
        var rejected = sdkReportingCredentialFailure(
                new java.util.concurrent.RejectedExecutionException("queue is full"));

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(rejected));
    }

    private static final StorageTarget TARGET = new StorageTarget(
            "orders-large-payloads",
            "example-claim-checks-orders",
            "eu-west-1",
            "arn:aws:iam::111122223333:role/claim-check/orders",
            "111122223333",
            "example-external-id-change-me",
            "orders.large"
    );

    @Test
    void missingObjectIsTheOnlyNotFound() {
        assertEquals(Reason.NOT_FOUND, S3Failures.classify(NoSuchKeyException.builder().build()));
        assertEquals(Reason.NOT_FOUND, S3Failures.classify(s3Exception(404, "NoSuchKey")));
    }

    @Test
    void missingBucketIsNotReportedAsAMissingObject() {
        assertEquals(Reason.OTHER, S3Failures.classify(NoSuchBucketException.builder()
                        .awsErrorDetails(AwsErrorDetails.builder().errorCode("NoSuchBucket").build())
                        .statusCode(404)
                        .build()),
                "NOT_FOUND becomes CORRUPT_MESSAGE on fetch (ADR 0004), so a bucket that does not exist "
                        + "is operational and must stay retriable");
        assertEquals(Reason.OTHER, S3Failures.classify(s3Exception(404, "NoSuchBucket")));
    }

    @Test
    void forbiddenInPlaceOfNotFoundStaysRetriable() {
        assertEquals(Reason.ACCESS_DENIED, S3Failures.classify(s3Exception(403, "AccessDenied")),
                "without s3:ListBucket S3 answers 403 for a missing object (ADR 0009), and reporting "
                        + "NOT_FOUND would surface a permission problem as a corrupt record");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "AccessDenied",
            "AccessDeniedException",
            "ExpiredToken",
            "InvalidAccessKeyId",
            "InvalidClientTokenId",
            "SignatureDoesNotMatch"
    })
    void credentialAndAuthorizationFailuresAreAccessDenied(String errorCode) {
        assertEquals(Reason.ACCESS_DENIED, S3Failures.classify(s3Exception(400, errorCode)));
    }

    @Test
    void errorCodeMatchingIgnoresCase() {
        assertEquals(Reason.ACCESS_DENIED, S3Failures.classify(s3Exception(400, "accessdenied")));
        assertEquals(Reason.NOT_FOUND, S3Failures.classify(s3Exception(404, "NOSUCHKEY")));
    }

    @ParameterizedTest
    @CsvSource({
            "429, TooManyRequests",
            "503, SlowDown",
            "500, InternalError",
            "502, BadGateway",
            "504, GatewayTimeout"
    })
    void throttlingAndServerErrorsAreThrottledOrUnavailable(int statusCode, String errorCode) {
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(s3Exception(statusCode, errorCode)));
    }

    @Test
    void stsFailuresAreClassifiedLikeS3Failures() {
        var denied = (StsException) StsException.builder()
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build())
                .statusCode(403)
                .build();
        var unavailable = (StsException) StsException.builder()
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("ServiceUnavailable").build())
                .statusCode(503)
                .build();

        assertEquals(Reason.ACCESS_DENIED, S3Failures.classify(denied));
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(unavailable));
    }

    @Test
    void timeoutsAreReportedAsTimeout() {
        assertEquals(Reason.TIMEOUT, S3Failures.classify(ApiCallTimeoutException.create(Duration.ofSeconds(30).toMillis())));
        assertEquals(Reason.TIMEOUT,
                S3Failures.classify(ApiCallAttemptTimeoutException.create(Duration.ofSeconds(10).toMillis())));
        assertEquals(Reason.TIMEOUT, S3Failures.classify(new TimeoutException("timed out")));
        assertEquals(Reason.TIMEOUT, S3Failures.classify(s3Exception(408, "RequestTimeout")));
    }

    @Test
    void timeoutNestedInsideAClientExceptionIsStillATimeout() {
        var wrapped = SdkClientException.create("call failed", ApiCallTimeoutException.create(1_000));

        assertEquals(Reason.TIMEOUT, S3Failures.classify(wrapped));
    }

    @Test
    void connectionFailuresAreThrottledOrUnavailable() {
        var refused = SdkClientException.create("unable to connect", new ConnectException("connection refused"));
        var ioFailure = SdkClientException.create("broken pipe", new IOException("broken pipe"));

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(refused));
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(ioFailure));
    }

    @Test
    void unrecognisedFailuresAreOther() {
        assertEquals(Reason.OTHER, S3Failures.classify(new IllegalStateException("boom")));
        assertEquals(Reason.OTHER, S3Failures.classify(SdkClientException.create("no cause")));
    }

    @Test
    void selfReferencingCauseDoesNotLoopForever() {
        var looping = new RuntimeException("loops") {
            @Override
            public synchronized Throwable getCause() {
                return this;
            }
        };

        assertEquals(Reason.OTHER, S3Failures.classify(looping));
    }

    @Test
    void alreadyMappedFailuresPassThroughUnchanged() {
        var original = new ObjectStoreException(Reason.NOT_FOUND, "object not found");

        var mapped = S3Failures.toObjectStoreException("get", TARGET, new CompletionException(original));

        assertSame(original, mapped);
    }

    @Test
    void unwrapsCompletionAndExecutionWrappers() {
        var wrapped = new CompletionException(new ExecutionException(s3Exception(503, "SlowDown")));

        var mapped = S3Failures.toObjectStoreException("put", TARGET, wrapped);

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, mapped.reason());
    }

    @Test
    void messageNamesTheOperationReasonStatusTopicAndStorageIdOnly() {
        var mapped = S3Failures.toObjectStoreException("get", TARGET, s3Exception(403, "AccessDenied"));
        var message = mapped.getMessage();

        assertTrue(message.contains("get"), message);
        assertTrue(message.contains("ACCESS_DENIED"), message);
        assertTrue(message.contains("status=403"), message);
        assertTrue(message.contains("orders.large"), message);
        assertTrue(message.contains("orders-large-payloads"), message);
    }

    @Test
    void messageNeverExposesBucketRoleAccountOrExternalId() {
        var mapped = S3Failures.toObjectStoreException("put", TARGET, s3Exception(500, "InternalError"));
        var message = mapped.getMessage();

        assertFalse(message.contains("example-claim-checks-orders"), message);
        assertFalse(message.contains("arn:aws:iam"), message);
        assertFalse(message.contains("111122223333"), message);
        assertFalse(message.contains("example-external-id-change-me"), message);
    }

    @Test
    void theSdkFailureIsNeverAttachedAsTheCause() {
        var original = s3Exception(500, "InternalError");

        var mapped = S3Failures.toObjectStoreException("put", TARGET, new CompletionException(original));

        assertNotSame(original, mapped.getCause());
        for (var link : chainOf(mapped)) {
            assertFalse(link instanceof SdkException,
                    "an SDK exception reached the chain: " + link.getClass().getName());
        }
    }

    @Test
    void theChainEndsAtTheRedactedCause() {
        var mapped = S3Failures.toObjectStoreException("get", TARGET, s3Exception(404, "NoSuchKey"));

        var cause = mapped.getCause();

        assertTrue(cause instanceof S3Failures.RedactedCause, String.valueOf(cause));
        assertNull(cause.getCause(), "a redacted cause carries no further causes");
    }

    @Test
    void noServiceMessageTextSurvivesAnywhereInTheChain() {
        var original = s3ExceptionWithMessage(400, "InvalidArgument",
                "Invalid argument for key orders.large/9f2b" + "c7 token=should-not-appear");

        var mapped = S3Failures.toObjectStoreException("get", TARGET, original);

        assertNowhereInChain(mapped, "should-not-appear");
        assertNowhereInChain(mapped, "9f2b" + "c7");
        assertNowhereInChain(mapped, "Invalid argument for key");
    }

    @Test
    void aClientFailureNeverRepeatsTheEndpointItCouldNotReach() {
        var original = SdkClientException.builder()
                .message("Unable to execute HTTP request: Connect to minio.example:9000 failed")
                .cause(new ConnectException("Connection refused: minio.example/203.0.113.7:9000"))
                .build();

        var mapped = S3Failures.toObjectStoreException("put", TARGET, original);

        assertNowhereInChain(mapped, "minio.example");
        assertNowhereInChain(mapped, "203.0.113.7");
        assertNowhereInChain(mapped, "9000");
    }

    @Test
    void theRedactedCauseKeepsTheStatusErrorCodeAndRequestId() {
        var original = s3ExceptionWithRequestId(503, "SlowDown", "XY7Z-REQUEST-9");

        var mapped = S3Failures.toObjectStoreException("put", TARGET, original);
        var summary = mapped.getCause().getMessage();

        assertTrue(summary.contains("status=503"), summary);
        assertTrue(summary.contains("errorCode=SlowDown"), summary);
        assertTrue(summary.contains("requestId=XY7Z-REQUEST-9"), summary);
    }

    @Test
    void theRedactedCauseNamesTheChainOfExceptionTypes() {
        var original = SdkClientException.builder()
                .message("Unable to execute HTTP request")
                .cause(new ConnectException("Connection refused"))
                .build();

        var mapped = S3Failures.toObjectStoreException("get", TARGET, original);
        var summary = mapped.getCause().getMessage();

        assertTrue(summary.contains("SdkClientException"), summary);
        assertTrue(summary.contains("ConnectException"), summary);
    }

    @Test
    void aServiceFieldThatIsNotAPlainTokenIsDropped() {
        var original = s3ExceptionWithRequestId(500, "InternalError", "id with spaces and <angle> brackets");

        var mapped = S3Failures.toObjectStoreException("put", TARGET, original);
        var summary = mapped.getCause().getMessage();

        assertFalse(summary.contains("requestId"), summary);
        assertNowhereInChain(mapped, "angle");
    }

    @Test
    void anOverlongServiceFieldIsDropped() {
        var original = s3ExceptionWithRequestId(500, "InternalError", "a".repeat(65));

        var mapped = S3Failures.toObjectStoreException("put", TARGET, original);

        assertFalse(mapped.getCause().getMessage().contains("requestId"), mapped.getCause().getMessage());
    }

    @Test
    void theRedactedCauseKeepsTheOriginalStackTraceSoTheFailureIsStillLocatable() {
        var original = s3Exception(500, "InternalError");

        var mapped = S3Failures.toObjectStoreException("put", TARGET, original);

        assertArrayEquals(original.getStackTrace(), mapped.getCause().getStackTrace());
    }

    /**
     * Fails when {@code value} appears in the message or rendering of any link in
     * {@code failure}'s chain, which is what a logged stack trace would print.
     */
    private static void assertNowhereInChain(Throwable failure, String value) {
        for (var link : chainOf(failure)) {
            var message = String.valueOf(link.getMessage());
            assertFalse(message.contains(value),
                    "%s leaked through %s message: %s".formatted(value, link.getClass().getSimpleName(), message));
            var rendered = link.toString();
            assertFalse(rendered.contains(value),
                    "%s leaked through %s toString: %s".formatted(value, link.getClass().getSimpleName(), rendered));
        }
    }

    private static List<Throwable> chainOf(Throwable failure) {
        var chain = new ArrayList<Throwable>();
        for (var current = failure; current != null && !chain.contains(current); current = current.getCause()) {
            chain.add(current);
        }
        return chain;
    }

    /**
     * Wraps {@code cause} the way the SDK does when credential resolution fails, which is why a
     * failure this store already classified arrives nested rather than at the top of the chain.
     */
    private static SdkClientException sdkReportingCredentialFailure(Throwable cause) {
        return SdkClientException.builder()
                .message("Unable to load credentials")
                .cause(cause)
                .build();
    }

    private static S3Exception s3ExceptionWithMessage(int statusCode, String errorCode, String message) {
        return (S3Exception) S3Exception.builder()
                .statusCode(statusCode)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode(errorCode)
                        .errorMessage(message)
                        .serviceName("S3")
                        .build())
                .message(message)
                .build();
    }

    private static S3Exception s3ExceptionWithRequestId(int statusCode, String errorCode, String requestId) {
        return (S3Exception) S3Exception.builder()
                .statusCode(statusCode)
                .requestId(requestId)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode(errorCode)
                        .serviceName("S3")
                        .build())
                .message("service error")
                .build();
    }

    private static S3Exception s3Exception(int statusCode, String errorCode) {
        return (S3Exception) S3Exception.builder()
                .statusCode(statusCode)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode(errorCode)
                        .serviceName("S3")
                        .build())
                .message("service error")
                .build();
    }
}
