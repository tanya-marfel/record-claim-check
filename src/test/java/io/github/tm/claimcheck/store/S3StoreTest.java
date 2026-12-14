/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3StoreTest {

    private static final StorageTarget ORDERS_TARGET = new StorageTarget(
            "orders-large-payloads",
            "example-claim-checks-orders",
            "eu-west-1",
            "arn:aws:iam::111122223333:role/claim-check/orders",
            "111122223333",
            "example-external-id-change-me",
            "orders.large"
    );

    private static final StorageTarget PAYMENTS_TARGET = new StorageTarget(
            "payments-large-payloads",
            "example-claim-checks-payments",
            "us-east-1",
            "arn:aws:iam::444455556666:role/claim-check/payments",
            "444455556666",
            null,
            "payments.large"
    );

    /** Generous bound for cases that are not about the size limit itself. */
    private static final long MAX_BYTES = 64 * 1024;

    private static final String OBJECT_KEY =
            "claim-checks/orders.large/9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

    private final FakeS3ClientSupplier supplier = new FakeS3ClientSupplier();
    private final S3Store store = new S3Store(supplier);

    @Test
    void putSendsBucketKeyAndExpectedBucketOwner() {
        var value = "large-record-value".getBytes(StandardCharsets.UTF_8);

        assertNull(join(store.put(ORDERS_TARGET, OBJECT_KEY, value)));

        var request = supplier.client().putRequests().getFirst();
        assertEquals("example-claim-checks-orders", request.bucket());
        assertEquals(OBJECT_KEY, request.key());
        assertEquals("111122223333", request.expectedBucketOwner());
        assertEquals((long) value.length, request.contentLength());
        assertArrayEquals(value, supplier.client().lastPutBody());
    }

    @Test
    void putAttachesTheMappingsAssumedRoleCredentials() {
        store.put(ORDERS_TARGET, OBJECT_KEY, "v".getBytes(StandardCharsets.UTF_8));

        var override = supplier.client().putRequests().getFirst().overrideConfiguration().orElseThrow();
        assertSame(supplier.credentials(), override.credentialsIdentityProvider().orElseThrow());
        assertEquals(1, supplier.credentialRequests().size());
        assertEquals(ORDERS_TARGET, supplier.credentialRequests().getFirst());
    }

    @Test
    void getReturnsTheStoredBytes() {
        var stored = "restored-record-value".getBytes(StandardCharsets.UTF_8);
        supplier.client().storedObject(stored);

        assertArrayEquals(stored, join(store.get(ORDERS_TARGET, OBJECT_KEY, MAX_BYTES)));

        var request = supplier.client().getRequests().getFirst();
        assertEquals("example-claim-checks-orders", request.bucket());
        assertEquals(OBJECT_KEY, request.key());
        assertEquals("111122223333", request.expectedBucketOwner());
    }

    @Test
    void getAttachesTheMappingsAssumedRoleCredentials() {
        store.get(ORDERS_TARGET, OBJECT_KEY, MAX_BYTES);

        var override = supplier.client().getRequests().getFirst().overrideConfiguration().orElseThrow();
        assertSame(supplier.credentials(), override.credentialsIdentityProvider().orElseThrow());
    }

    @Test
    void eachTargetIsResolvedSeparately() {
        store.put(ORDERS_TARGET, OBJECT_KEY, "a".getBytes(StandardCharsets.UTF_8));
        store.put(PAYMENTS_TARGET, OBJECT_KEY, "b".getBytes(StandardCharsets.UTF_8));

        assertEquals(2, supplier.clientRequests().size());
        assertEquals("444455556666", supplier.client().putRequests().get(1).expectedBucketOwner());
        assertEquals("example-claim-checks-payments", supplier.client().putRequests().get(1).bucket());
    }

    @Test
    void missingObjectFailsGetWithNotFound() {
        supplier.client().failGet(NoSuchKeyException.builder().build());

        assertEquals(Reason.NOT_FOUND, reasonOf(store.get(ORDERS_TARGET, OBJECT_KEY, MAX_BYTES)));
    }

    @Test
    void unavailableStoreFailsPutRetriably() {
        supplier.client().failPut(S3Exception.builder()
                .statusCode(503)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("SlowDown").build())
                .build());

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, reasonOf(store.put(ORDERS_TARGET, OBJECT_KEY, new byte[1])));
    }

    @Test
    void deniedAccessFailsGetWithAccessDenied() {
        supplier.client().failGet(S3Exception.builder()
                .statusCode(403)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build())
                .build());

        assertEquals(Reason.ACCESS_DENIED, reasonOf(store.get(ORDERS_TARGET, OBJECT_KEY, MAX_BYTES)));
    }

    @Test
    void failureToBuildAClientFailsTheStageInsteadOfThrowing() {
        supplier.failClientLookup(SdkClientException.create("no credentials configured"));

        var putStage = store.put(ORDERS_TARGET, OBJECT_KEY, new byte[1]);
        var getStage = store.get(ORDERS_TARGET, OBJECT_KEY, MAX_BYTES);

        assertEquals(Reason.OTHER, reasonOf(putStage));
        assertEquals(Reason.OTHER, reasonOf(getStage));
    }

    @Test
    void closedStoreRefusesOperationsWithoutCallingS3() {
        store.close();

        assertEquals(Reason.OTHER, reasonOf(store.put(ORDERS_TARGET, OBJECT_KEY, new byte[1])));
        assertEquals(Reason.OTHER, reasonOf(store.get(ORDERS_TARGET, OBJECT_KEY, MAX_BYTES)));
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

    @Test
    void rejectsNullTarget() {
        assertThrows(NullPointerException.class, () -> store.put(null, OBJECT_KEY, new byte[1]));
        assertThrows(NullPointerException.class, () -> store.get(null, OBJECT_KEY, MAX_BYTES));
    }

    @Test
    void rejectsNullValue() {
        assertThrows(NullPointerException.class, () -> store.put(ORDERS_TARGET, OBJECT_KEY, null));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t"})
    void rejectsBlankObjectKey(String objectKey) {
        assertThrows(IllegalArgumentException.class, () -> store.put(ORDERS_TARGET, objectKey, new byte[1]));
        assertThrows(IllegalArgumentException.class, () -> store.get(ORDERS_TARGET, objectKey, MAX_BYTES));
    }

    @Test
    void rejectsAnObjectLargerThanTheRecordClaims() {
        supplier.client().storedObject(new byte[64 * 1024]);

        var failure = failureOf(store.get(ORDERS_TARGET, OBJECT_KEY, 1024));

        assertEquals(Reason.OTHER, failure.reason(),
                "an oversized object is a storage problem, not a record the consumer should disown");
    }

    @Test
    void rejectsAnObjectThatUnderstatesItsLength() {
        // The response claims the envelope's size but the body keeps coming: the bound is
        // enforced on the bytes as they arrive, not on what the response says about them.
        supplier.client().storedObject(new byte[64 * 1024]);
        supplier.client().declaredContentLength(1024L);

        assertEquals(Reason.OTHER, reasonOf(store.get(ORDERS_TARGET, OBJECT_KEY, 1024)));
    }

    @Test
    void acceptsAnObjectExactlyAtTheLimit() {
        var stored = new byte[1024];
        supplier.client().storedObject(stored);

        assertArrayEquals(stored, join(store.get(ORDERS_TARGET, OBJECT_KEY, stored.length)));
    }

    @Test
    void theOversizeFailureNamesNeitherTheKeyNorTheBucket() {
        supplier.client().storedObject(new byte[4096]);

        var message = failureOf(store.get(ORDERS_TARGET, OBJECT_KEY, 16)).getMessage();

        assertFalse(message.contains(OBJECT_KEY));
        assertFalse(message.contains("example-claim-checks-orders"));
        assertTrue(message.contains("orders-large-payloads"), "operators still need the storage id");
    }

    @Test
    void rejectsANegativeSizeLimit() {
        assertThrows(IllegalArgumentException.class, () -> store.get(ORDERS_TARGET, OBJECT_KEY, -1));
    }

    @Test
    void storeDoesNotExposeADeleteOperation() {
        // ADR 0005: object lifetime belongs to the bucket lifecycle rule, never to the filter.
        var hasDelete = java.util.Arrays.stream(S3Store.class.getDeclaredMethods())
                .anyMatch(method -> method.getName().toLowerCase(java.util.Locale.ROOT).contains("delete"));

        assertFalse(hasDelete);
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
