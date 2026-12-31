/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import software.amazon.awssdk.awscore.AwsRequest;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static io.github.tm.claimcheck.store.TestTargets.ORDERS;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_ACCOUNT_ID;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_BUCKET;
import static io.github.tm.claimcheck.store.TestTargets.ORDERS_STORAGE_ID;
import static io.github.tm.claimcheck.store.TestTargets.PAYMENTS;
import static io.github.tm.claimcheck.store.TestTargets.PAYMENTS_ACCOUNT_ID;
import static io.github.tm.claimcheck.store.TestTargets.PAYMENTS_BUCKET;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3StoreTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    /** Generous bound for cases that are not about the size limit itself. */
    private static final long MAX_BYTES = 64 * 1024;

    private static final int SMALL_LIMIT = 1024;
    private static final int OVERSIZED_OBJECT = 64 * 1024;
    private static final byte[] ANY_VALUE = new byte[1];

    private static final String OBJECT_KEY =
            "claim-checks/orders.large/9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

    private final FakeS3ClientSupplier supplier = new FakeS3ClientSupplier();
    private final S3Store store = new S3Store(supplier);

    @Test
    void putSendsBucketKeyAndExpectedBucketOwner() {
        var value = "large-record-value".getBytes(StandardCharsets.UTF_8);

        assertNull(join(store.put(ORDERS, OBJECT_KEY, value, TIMEOUT)));

        var request = supplier.client().putRequests().getFirst();
        assertEquals(ORDERS_BUCKET, request.bucket());
        assertEquals(OBJECT_KEY, request.key());
        assertEquals(ORDERS_ACCOUNT_ID, request.expectedBucketOwner());
        assertEquals((long) value.length, request.contentLength());
        assertArrayEquals(value, supplier.client().lastPutBody());
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void everyOperationAttachesTheMappingsAssumedRoleCredentials(S3Operation operation) {
        perform(operation);

        var override = requestSentFor(operation).overrideConfiguration().orElseThrow();
        var attached = override.credentialsIdentityProvider().orElseThrow()
                .resolveIdentity(ResolveIdentityRequest.builder().build());
        assertTrue(attached.isDone(),
                "signing must never wait on the attached provider, so it has to hold its identity already");
        assertEquals(identityOf(supplier.credentials()), attached.join());
        assertEquals(List.of(ORDERS), supplier.credentialRequests());
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void theAttachedProviderRendersNothingThatIdentifiesTheCredentials(S3Operation operation) {
        perform(operation);

        var attached = requestSentFor(operation).overrideConfiguration().orElseThrow()
                .credentialsIdentityProvider().orElseThrow();

        assertEquals("ResolvedIdentity", attached.toString(),
                "the attached provider is rendered into SDK logs and failures, so it must name nothing");
        assertFalse(attached.toString().contains(identityOf(supplier.credentials()).accessKeyId()),
                "the attached provider must not render the access key id");
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void everyRequestCarriesTheCallersTimeoutAsItsCallTimeout(S3Operation operation) {
        perform(operation);

        assertCallTimeoutIsJustUnder(TIMEOUT, requestSentFor(operation));
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void sendsNoRequestOnceLessThanAMillisecondIsLeft(S3Operation operation) {
        var spent = Duration.ofNanos(1);

        assertEquals(Reason.TIMEOUT, reasonOf(perform(operation, ORDERS, spent)));
        assertEquals(List.of(), requestsSentFor(operation));
    }

    @Test
    void getReturnsTheStoredBytes() {
        var stored = "restored-record-value".getBytes(StandardCharsets.UTF_8);
        supplier.client().storedObject(stored);

        assertArrayEquals(stored, join(store.get(ORDERS, OBJECT_KEY, MAX_BYTES, TIMEOUT)));

        var request = supplier.client().getRequests().getFirst();
        assertEquals(ORDERS_BUCKET, request.bucket());
        assertEquals(OBJECT_KEY, request.key());
        assertEquals(ORDERS_ACCOUNT_ID, request.expectedBucketOwner());
    }

    @Test
    void eachTargetIsResolvedSeparately() {
        store.put(ORDERS, OBJECT_KEY, "a".getBytes(StandardCharsets.UTF_8), TIMEOUT);
        store.put(PAYMENTS, OBJECT_KEY, "b".getBytes(StandardCharsets.UTF_8), TIMEOUT);

        assertEquals(2, supplier.clientRequests().size());
        assertEquals(PAYMENTS_ACCOUNT_ID, supplier.client().putRequests().get(1).expectedBucketOwner());
        assertEquals(PAYMENTS_BUCKET, supplier.client().putRequests().get(1).bucket());
    }

    @ParameterizedTest
    @MethodSource("storageFailuresAndTheirReasons")
    void aStorageFailureIsReportedWithItsReason(S3Operation operation, Throwable failure, Reason expected) {
        failNext(operation, failure);

        assertEquals(expected, reasonOf(perform(operation)));
    }

    static Stream<Arguments> storageFailuresAndTheirReasons() {
        return Stream.of(
                Arguments.argumentSet("get of a missing object",
                        S3Operation.GET, NoSuchKeyException.builder().build(), Reason.NOT_FOUND),
                Arguments.argumentSet("get while the store is unavailable",
                        S3Operation.GET, serviceFailure(HttpStatusCode.SERVICE_UNAVAILABLE, "SlowDown"),
                        Reason.THROTTLED_OR_UNAVAILABLE),
                Arguments.argumentSet("put while the store is unavailable",
                        S3Operation.PUT, serviceFailure(HttpStatusCode.SERVICE_UNAVAILABLE, "SlowDown"),
                        Reason.THROTTLED_OR_UNAVAILABLE),
                Arguments.argumentSet("get without permission",
                        S3Operation.GET, serviceFailure(HttpStatusCode.FORBIDDEN, "AccessDenied"),
                        Reason.ACCESS_DENIED),
                Arguments.argumentSet("put without permission",
                        S3Operation.PUT, serviceFailure(HttpStatusCode.FORBIDDEN, "AccessDenied"),
                        Reason.ACCESS_DENIED));
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void failureToBuildAClientFailsTheStageInsteadOfThrowing(S3Operation operation) {
        supplier.failClientLookup(SdkClientException.create("no credentials configured"));

        assertEquals(Reason.OTHER, reasonOf(perform(operation)));
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void closedStoreRefusesOperationsWithoutCallingS3(S3Operation operation) {
        store.close();

        assertEquals(Reason.OTHER, reasonOf(perform(operation)));
        assertTrue(supplier.client().putRequests().isEmpty());
        assertTrue(supplier.client().getRequests().isEmpty());
    }

    @Test
    void closeReleasesTheClientSupplier() {
        assertFalse(supplier.isClosed());

        store.close();

        assertTrue(supplier.isClosed());
    }

    @Test
    void closeIsIdempotent() {
        store.close();
        store.close();

        assertTrue(supplier.isClosed());
    }

    @ParameterizedTest
    @EnumSource(S3Operation.class)
    void rejectsNullTarget(S3Operation operation) {
        assertThrows(NullPointerException.class, () -> perform(operation, null));
    }

    @Test
    void rejectsNullValue() {
        assertThrows(NullPointerException.class, () -> store.put(ORDERS, OBJECT_KEY, null, TIMEOUT));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t"})
    void rejectsBlankObjectKey(String objectKey) {
        assertThrows(IllegalArgumentException.class, () -> store.put(ORDERS, objectKey, ANY_VALUE, TIMEOUT));
        assertThrows(IllegalArgumentException.class, () -> store.get(ORDERS, objectKey, MAX_BYTES, TIMEOUT));
    }

    @Test
    void rejectsAnObjectLargerThanTheRecordClaims() {
        supplier.client().storedObject(new byte[OVERSIZED_OBJECT]);

        var failure = failureOf(store.get(ORDERS, OBJECT_KEY, SMALL_LIMIT, TIMEOUT));

        assertEquals(Reason.OTHER, failure.reason(),
                "an oversized object is a storage problem, not a record the consumer should disown");
    }

    @Test
    void rejectsAnObjectThatUnderstatesItsLength() {
        supplier.client().storedObject(new byte[OVERSIZED_OBJECT]);
        supplier.client().declaredContentLength((long) SMALL_LIMIT);

        assertEquals(Reason.OTHER, reasonOf(store.get(ORDERS, OBJECT_KEY, SMALL_LIMIT, TIMEOUT)),
                "the bound is enforced on the bytes as they arrive, not on what the response claims");
    }

    @Test
    void acceptsAnObjectExactlyAtTheLimit() {
        var stored = new byte[SMALL_LIMIT];
        supplier.client().storedObject(stored);

        assertArrayEquals(stored, join(store.get(ORDERS, OBJECT_KEY, stored.length, TIMEOUT)));
    }

    @Test
    void theOversizeFailureNamesNeitherTheKeyNorTheBucket() {
        supplier.client().storedObject(new byte[SMALL_LIMIT]);

        var message = failureOf(store.get(ORDERS, OBJECT_KEY, SMALL_LIMIT / 2, TIMEOUT)).getMessage();

        assertFalse(message.contains(OBJECT_KEY));
        assertFalse(message.contains(ORDERS_BUCKET));
        assertTrue(message.contains(ORDERS_STORAGE_ID), "operators still need the storage id");
    }

    @Test
    void rejectsANegativeSizeLimit() {
        assertThrows(IllegalArgumentException.class, () -> store.get(ORDERS, OBJECT_KEY, -1, TIMEOUT));
    }

    @Test
    void storeDoesNotExposeADeleteOperation() {
        var hasDelete = Arrays.stream(S3Store.class.getDeclaredMethods())
                .anyMatch(method -> method.getName().toLowerCase(Locale.ROOT).contains("delete"));

        assertFalse(hasDelete,
                "object lifetime belongs to the bucket lifecycle rule, never to the filter (ADR 0005)");
    }

    private static AwsCredentialsIdentity identityOf(IdentityProvider<AwsCredentialsIdentity> provider) {
        return provider.resolveIdentity(ResolveIdentityRequest.builder().build()).join();
    }

    private static void assertCallTimeoutIsJustUnder(Duration callersTimeout, AwsRequest request) {
        var callTimeout = request.overrideConfiguration().orElseThrow().apiCallTimeout().orElseThrow();
        assertTrue(callTimeout.compareTo(callersTimeout) <= 0, "longer than the caller waits: " + callTimeout);
        assertTrue(callTimeout.compareTo(callersTimeout.minusSeconds(1)) > 0,
                "far shorter than asked: " + callTimeout);
    }

    private CompletionStage<?> perform(S3Operation operation) {
        return perform(operation, ORDERS);
    }

    private CompletionStage<?> perform(S3Operation operation, StorageTarget target) {
        return perform(operation, target, TIMEOUT);
    }

    private CompletionStage<?> perform(S3Operation operation, StorageTarget target, Duration timeout) {
        return switch (operation) {
            case PUT -> store.put(target, OBJECT_KEY, ANY_VALUE, timeout);
            case GET -> store.get(target, OBJECT_KEY, MAX_BYTES, timeout);
        };
    }

    private List<? extends AwsRequest> requestsSentFor(S3Operation operation) {
        return switch (operation) {
            case PUT -> supplier.client().putRequests();
            case GET -> supplier.client().getRequests();
        };
    }

    private void failNext(S3Operation operation, Throwable failure) {
        switch (operation) {
            case PUT -> supplier.client().failPut(failure);
            case GET -> supplier.client().failGet(failure);
        }
    }

    private AwsRequest requestSentFor(S3Operation operation) {
        return switch (operation) {
            case PUT -> supplier.client().putRequests().getFirst();
            case GET -> supplier.client().getRequests().getFirst();
        };
    }

    private static S3Exception serviceFailure(int statusCode, String errorCode) {
        return (S3Exception) S3Exception.builder()
                .statusCode(statusCode)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
                .build();
    }

    private static ObjectStoreException failureOf(CompletionStage<?> stage) {
        var failure = assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join());
        return (ObjectStoreException) failure.getCause();
    }

    private static <T> T join(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    private static Reason reasonOf(CompletionStage<?> stage) {
        var error = assertThrows(CompletionException.class, () -> join(stage));
        var cause = error.getCause();
        assertTrue(cause instanceof ObjectStoreException, "expected ObjectStoreException but got " + cause);
        return ((ObjectStoreException) cause).reason();
    }
}
