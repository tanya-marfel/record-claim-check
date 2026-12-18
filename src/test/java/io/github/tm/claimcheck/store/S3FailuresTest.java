/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.IOException;
import java.net.ConnectException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sts.model.StsException;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static io.github.tm.claimcheck.store.TestTargets.ORDERS;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_ACCOUNT_ID;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_BUCKET;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_EXTERNAL_ID;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_ROLE_ARN;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_STORAGE_ID;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_TOPIC;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3FailuresTest {

    private static final String ACCESS_DENIED = "AccessDenied";
    private static final String INTERNAL_ERROR = "InternalError";
    private static final String SLOW_DOWN = "SlowDown";
    private static final String NO_SUCH_BUCKET = "NoSuchBucket";
    private static final String NO_SUCH_KEY = "NoSuchKey";

    private static final long SOME_TIMEOUT_MILLIS = 1_000;

    private static final int LONGEST_KEPT_FIELD = 64;

    @Test
    void returnsAnAlreadyClassifiedFailureFoundDeeperInTheChain() {
        var shed = new ObjectStoreException(Reason.THROTTLED_OR_UNAVAILABLE, "resolver queue is full");
        var wrapped = sdkReportingCredentialFailure(new CompletionException(shed));

        var mapped = S3Failures.toObjectStoreException(S3Operation.GET, ORDERS, wrapped);

        assertSame(shed, mapped, "an already-classified failure keeps its reason and message");
    }

    @Test
    void classifiesShedWorkAsThrottledRatherThanUnknown() {
        var rejected = sdkReportingCredentialFailure(new RejectedExecutionException("queue is full"));

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(rejected));
    }

    @ParameterizedTest
    @MethodSource("missingObjectFailures")
    void missingObjectIsTheOnlyNotFound(Throwable failure) {
        assertEquals(Reason.NOT_FOUND, S3Failures.classify(failure));
    }

    static Stream<Arguments> missingObjectFailures() {
        return Stream.of(
                Arguments.argumentSet("typed NoSuchKeyException", NoSuchKeyException.builder().build()),
                Arguments.argumentSet("404 carrying the NoSuchKey error code",
                        s3Exception(HttpStatusCode.NOT_FOUND, NO_SUCH_KEY)));
    }

    @Test
    void missingBucketIsNotReportedAsAMissingObject() {
        var missingBucket = NoSuchBucketException.builder()
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(NO_SUCH_BUCKET).build())
                .statusCode(HttpStatusCode.NOT_FOUND)
                .build();

        assertEquals(Reason.OTHER, S3Failures.classify(missingBucket),
                "NOT_FOUND becomes CORRUPT_MESSAGE on fetch (ADR 0004), so a bucket that does not exist "
                        + "is operational and must stay retriable");
        assertEquals(Reason.OTHER,
                S3Failures.classify(s3Exception(HttpStatusCode.NOT_FOUND, NO_SUCH_BUCKET)));
    }

    @Test
    void forbiddenInPlaceOfNotFoundStaysRetriable() {
        assertEquals(Reason.ACCESS_DENIED,
                S3Failures.classify(s3Exception(HttpStatusCode.FORBIDDEN, ACCESS_DENIED)),
                "without s3:ListBucket S3 answers 403 for a missing object (ADR 0009), and reporting "
                        + "NOT_FOUND would surface a permission problem as a corrupt record");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            ACCESS_DENIED,
            "AccessDeniedException",
            "ExpiredToken",
            "InvalidAccessKeyId",
            "InvalidClientTokenId",
            "SignatureDoesNotMatch"
    })
    void credentialAndAuthorizationFailuresAreAccessDenied(String errorCode) {
        assertEquals(Reason.ACCESS_DENIED,
                S3Failures.classify(s3Exception(HttpStatusCode.BAD_REQUEST, errorCode)));
    }

    @ParameterizedTest
    @MethodSource("errorCodesInAnotherCase")
    void errorCodeMatchingIgnoresCase(int statusCode, String errorCode, Reason expected) {
        assertEquals(expected, S3Failures.classify(s3Exception(statusCode, errorCode)));
    }

    static Stream<Arguments> errorCodesInAnotherCase() {
        return Stream.of(
                Arguments.of(HttpStatusCode.BAD_REQUEST, ACCESS_DENIED.toLowerCase(Locale.ROOT), Reason.ACCESS_DENIED),
                Arguments.of(HttpStatusCode.NOT_FOUND, NO_SUCH_KEY.toUpperCase(Locale.ROOT), Reason.NOT_FOUND));
    }

    @ParameterizedTest
    @MethodSource("throttlingAndServerErrors")
    void throttlingAndServerErrorsAreThrottledOrUnavailable(int statusCode, String errorCode) {
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(s3Exception(statusCode, errorCode)));
    }

    static Stream<Arguments> throttlingAndServerErrors() {
        return Stream.of(
                Arguments.of(HttpStatusCode.THROTTLING, "TooManyRequests"),
                Arguments.of(HttpStatusCode.SERVICE_UNAVAILABLE, SLOW_DOWN),
                Arguments.of(HttpStatusCode.INTERNAL_SERVER_ERROR, INTERNAL_ERROR),
                Arguments.of(HttpStatusCode.BAD_GATEWAY, "BadGateway"),
                Arguments.of(HttpStatusCode.GATEWAY_TIMEOUT, "GatewayTimeout"));
    }

    @ParameterizedTest
    @MethodSource("stsFailures")
    void stsFailuresAreClassifiedLikeS3Failures(Throwable failure, Reason expected) {
        assertEquals(expected, S3Failures.classify(failure));
    }

    static Stream<Arguments> stsFailures() {
        return Stream.of(
                Arguments.argumentSet("access denied",
                        stsException(HttpStatusCode.FORBIDDEN, ACCESS_DENIED), Reason.ACCESS_DENIED),
                Arguments.argumentSet("service unavailable",
                        stsException(HttpStatusCode.SERVICE_UNAVAILABLE, "ServiceUnavailable"),
                        Reason.THROTTLED_OR_UNAVAILABLE));
    }

    @ParameterizedTest
    @MethodSource("timeouts")
    void timeoutsAreReportedAsTimeout(Throwable failure) {
        assertEquals(Reason.TIMEOUT, S3Failures.classify(failure));
    }

    static Stream<Arguments> timeouts() {
        return Stream.of(
                Arguments.argumentSet("whole call timed out", ApiCallTimeoutException.create(SOME_TIMEOUT_MILLIS)),
                Arguments.argumentSet("one attempt timed out",
                        ApiCallAttemptTimeoutException.create(SOME_TIMEOUT_MILLIS)),
                Arguments.argumentSet("plain TimeoutException", new TimeoutException("timed out")),
                Arguments.argumentSet("408 from the service",
                        s3Exception(HttpStatusCode.REQUEST_TIMEOUT, "RequestTimeout")),
                Arguments.argumentSet("timeout nested inside a client exception",
                        SdkClientException.create("call failed", ApiCallTimeoutException.create(SOME_TIMEOUT_MILLIS))));
    }

    @ParameterizedTest
    @MethodSource("connectionFailures")
    void connectionFailuresAreThrottledOrUnavailable(Throwable failure) {
        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, S3Failures.classify(failure));
    }

    static Stream<Arguments> connectionFailures() {
        return Stream.of(
                Arguments.argumentSet("connection refused",
                        SdkClientException.create("unable to connect", new ConnectException("connection refused"))),
                Arguments.argumentSet("broken pipe",
                        SdkClientException.create("broken pipe", new IOException("broken pipe"))));
    }

    @ParameterizedTest
    @MethodSource("unrecognisedFailures")
    void unrecognisedFailuresAreOther(Throwable failure) {
        assertEquals(Reason.OTHER, S3Failures.classify(failure));
    }

    static Stream<Arguments> unrecognisedFailures() {
        return Stream.of(
                Arguments.argumentSet("unrelated runtime failure", new IllegalStateException("boom")),
                Arguments.argumentSet("client failure without a cause", SdkClientException.create("no cause")),
                Arguments.argumentSet("a status below the server errors",
                        s3Exception(HttpStatusCode.METHOD_NOT_ALLOWED, "MethodNotAllowed")));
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
    void causesThatLoopBackOnEachOtherDoNotLoopForever() {
        var first = new CyclicFailure();
        var second = new CyclicFailure();
        first.causedBy(second);
        second.causedBy(first);

        assertEquals(Reason.OTHER, S3Failures.classify(first));
    }

    @Test
    void alreadyMappedFailuresPassThroughUnchanged() {
        var original = new ObjectStoreException(Reason.NOT_FOUND, "object not found");

        var mapped = S3Failures.toObjectStoreException(S3Operation.GET, ORDERS, new CompletionException(original));

        assertSame(original, mapped);
    }

    @Test
    void unwrapsCompletionAndExecutionWrappers() {
        var wrapped = new CompletionException(
                new ExecutionException(s3Exception(HttpStatusCode.SERVICE_UNAVAILABLE, SLOW_DOWN)));

        var mapped = S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, wrapped);

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, mapped.reason());
    }

    @Test
    void messageNamesTheOperationReasonStatusTopicAndStorageIdOnly() {
        var original = s3Exception(HttpStatusCode.FORBIDDEN, ACCESS_DENIED);

        var message = S3Failures.toObjectStoreException(S3Operation.GET, ORDERS, original).getMessage();

        assertTrue(message.contains("S3 get failed"), message);
        assertTrue(message.contains("reason=ACCESS_DENIED"), message);
        assertTrue(message.contains("status=" + HttpStatusCode.FORBIDDEN), message);
        assertTrue(message.contains(ORDERS_TOPIC), message);
        assertTrue(message.contains(ORDERS_STORAGE_ID), message);
    }

    @Test
    void messageNeverExposesBucketRoleAccountOrExternalId() {
        var original = s3Exception(HttpStatusCode.INTERNAL_SERVER_ERROR, INTERNAL_ERROR);

        var message = S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, original).getMessage();

        assertFalse(message.contains(ORDERS_BUCKET), message);
        assertFalse(message.contains(ORDERS_ROLE_ARN), message);
        assertFalse(message.contains(ORDERS_ACCOUNT_ID), message);
        assertFalse(message.contains(ORDERS_EXTERNAL_ID), message);
    }

    @Test
    void anOversizedObjectIsReportedAsOtherAndNamesOnlyTheLimit() {
        var limit = 4096L;

        var failure = S3Failures.storedObjectTooLarge(ORDERS, limit);

        assertEquals(Reason.OTHER, failure.reason(), "NOT_FOUND would reach the consumer as a corrupt record");
        assertTrue(failure.getMessage().contains("exceeds maxBytes=" + limit), failure.getMessage());
        assertFalse(failure.getMessage().contains(ORDERS_BUCKET), failure.getMessage());
    }

    @Test
    void theSdkFailureIsNeverAttachedAsTheCause() {
        var original = s3Exception(HttpStatusCode.INTERNAL_SERVER_ERROR, INTERNAL_ERROR);

        var mapped = S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, new CompletionException(original));

        assertNotSame(original, mapped.getCause());
        for (var link : chainOf(mapped)) {
            assertFalse(link instanceof SdkException,
                    "an SDK exception reached the chain: " + link.getClass().getName());
        }
    }

    @Test
    void theChainEndsAtTheRedactedCause() {
        var original = s3Exception(HttpStatusCode.NOT_FOUND, NO_SUCH_KEY);

        var cause = S3Failures.toObjectStoreException(S3Operation.GET, ORDERS, original).getCause();

        assertTrue(cause instanceof S3Failures.RedactedCause, String.valueOf(cause));
        assertNull(cause.getCause(), "a redacted cause carries no further causes");
    }

    @Test
    void noServiceMessageTextSurvivesAnywhereInTheChain() {
        var original = s3ExceptionWithMessage(HttpStatusCode.BAD_REQUEST, "InvalidArgument",
                "Invalid argument for key " + ORDERS_TOPIC + "/9f2b" + "c7 token=should-not-appear");

        var mapped = S3Failures.toObjectStoreException(S3Operation.GET, ORDERS, original);

        assertNowhereInChain(mapped, "should-not-appear");
        assertNowhereInChain(mapped, "9f2b" + "c7");
        assertNowhereInChain(mapped, "Invalid argument for key");
    }

    @Test
    void aClientFailureNeverRepeatsTheEndpointItCouldNotReach() {
        var host = "minio.example";
        var address = "203.0.113.7";
        var port = "9000";
        var original = SdkClientException.builder()
                .message("Unable to execute HTTP request: Connect to " + host + ":" + port + " failed")
                .cause(new ConnectException("Connection refused: " + host + "/" + address + ":" + port))
                .build();

        var mapped = S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, original);

        assertNowhereInChain(mapped, host);
        assertNowhereInChain(mapped, address);
        assertNowhereInChain(mapped, port);
    }

    @Test
    void theRedactedCauseKeepsTheStatusErrorCodeAndRequestId() {
        var requestId = "XY7Z-REQUEST-9";
        var original = s3ExceptionWithRequestId(HttpStatusCode.SERVICE_UNAVAILABLE, SLOW_DOWN, requestId);

        var summary = redactedSummary(original);

        assertTrue(summary.contains("status=" + HttpStatusCode.SERVICE_UNAVAILABLE), summary);
        assertTrue(summary.contains("errorCode=" + SLOW_DOWN), summary);
        assertTrue(summary.contains("requestId=" + requestId), summary);
    }

    @Test
    void theRedactedCauseNamesTheChainOfExceptionTypes() {
        var original = SdkClientException.builder()
                .message("Unable to execute HTTP request")
                .cause(new ConnectException("Connection refused"))
                .build();

        var summary = redactedSummary(original);

        assertTrue(summary.contains("SdkClientException <- ConnectException"), summary);
    }

    @ParameterizedTest
    @MethodSource("serviceFieldsThatAreKept")
    void aShortPlainServiceFieldIsKept(String requestId) {
        var original = s3ExceptionWithRequestId(HttpStatusCode.INTERNAL_SERVER_ERROR, INTERNAL_ERROR, requestId);

        var summary = redactedSummary(original);

        assertTrue(summary.contains("requestId=" + requestId), summary);
    }

    static Stream<Arguments> serviceFieldsThatAreKept() {
        return Stream.of(
                Arguments.argumentSet("a single character", "a"),
                Arguments.argumentSet("exactly at the length limit", "a".repeat(LONGEST_KEPT_FIELD)));
    }

    @ParameterizedTest
    @MethodSource("serviceFieldsThatAreDropped")
    void aServiceFieldThatIsTooLongOrNotAPlainTokenIsDropped(String requestId) {
        var original = s3ExceptionWithRequestId(HttpStatusCode.INTERNAL_SERVER_ERROR, INTERNAL_ERROR, requestId);

        assertFalse(redactedSummary(original).contains("requestId"));
        assertNowhereInChain(S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, original), requestId);
    }

    static Stream<Arguments> serviceFieldsThatAreDropped() {
        return Stream.of(
                Arguments.argumentSet("one over the length limit", "a".repeat(LONGEST_KEPT_FIELD + 1)),
                Arguments.argumentSet("spaces and angle brackets", "id with spaces and <angle> brackets"));
    }

    @Test
    void theRedactedCauseKeepsTheOriginalStackTraceSoTheFailureIsStillLocatable() {
        var original = s3Exception(HttpStatusCode.INTERNAL_SERVER_ERROR, INTERNAL_ERROR);

        var mapped = S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, original);

        assertArrayEquals(original.getStackTrace(), mapped.getCause().getStackTrace());
    }

    private static String redactedSummary(Throwable original) {
        return S3Failures.toObjectStoreException(S3Operation.PUT, ORDERS, original).getCause().getMessage();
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

    private static S3Exception s3Exception(int statusCode, String errorCode) {
        return s3Exception(statusCode, errorCode, "service error", null);
    }

    private static S3Exception s3ExceptionWithMessage(int statusCode, String errorCode, String message) {
        return s3Exception(statusCode, errorCode, message, null);
    }

    private static S3Exception s3ExceptionWithRequestId(int statusCode, String errorCode, String requestId) {
        return s3Exception(statusCode, errorCode, "service error", requestId);
    }

    private static S3Exception s3Exception(int statusCode, String errorCode, String message, String requestId) {
        return (S3Exception) S3Exception.builder()
                .statusCode(statusCode)
                .requestId(requestId)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode(errorCode)
                        .errorMessage(message)
                        .serviceName("S3")
                        .build())
                .message(message)
                .build();
    }

    private static StsException stsException(int statusCode, String errorCode) {
        return (StsException) StsException.builder()
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
                .statusCode(statusCode)
                .build();
    }

    /**
     * Reports whatever it was last told caused it, so two of them can be made to cause each other.
     */
    private static final class CyclicFailure extends RuntimeException {

        private transient Throwable cause;

        void causedBy(Throwable cause) {
            this.cause = cause;
        }

        @Override
        public synchronized Throwable getCause() {
            return cause;
        }
    }
}
