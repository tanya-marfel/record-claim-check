/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3StoreTest {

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

        assertNull(join(store.put(ORDERS, OBJECT_KEY, value)));

        var request = supplier.client().putRequests().getFirst();
        assertEquals(ORDERS_BUCKET, request.bucket());
        assertEquals(OBJECT_KEY, request.key());
        assertEquals(ORDERS_ACCOUNT_ID, request.expectedBucketOwner());
        assertEquals((long) value.length, request.contentLength());
        assertArrayEquals(value, supplier.client().lastPutBody());
    }

    @Test
    void putAttachesTheMappingsAssumedRoleCredentials() {
        store.put(ORDERS, OBJECT_KEY, "v".getBytes(StandardCharsets.UTF_8));

        var override = supplier.client().putRequests().getFirst().overrideConfiguration().orElseThrow();
        assertSame(supplier.credentials(), override.credentialsIdentityProvider().orElseThrow());
        assertEquals(1, supplier.credentialRequests().size());
        assertEquals(ORDERS, supplier.credentialRequests().getFirst());
    }

    @Test
    void getReturnsTheStoredBytes() {
        var stored = "restored-record-value".getBytes(StandardCharsets.UTF_8);
        supplier.client().storedObject(stored);

        assertArrayEquals(stored, join(store.get(ORDERS, OBJECT_KEY, MAX_BYTES)));

        var request = supplier.client().getRequests().getFirst();
        assertEquals(ORDERS_BUCKET, request.bucket());
        assertEquals(OBJECT_KEY, request.key());
        assertEquals(ORDERS_ACCOUNT_ID, request.expectedBucketOwner());
    }

    @Test
    void getAttachesTheMappingsAssumedRoleCredentials() {
        store.get(ORDERS, OBJECT_KEY, MAX_BYTES);

        var override = supplier.client().getRequests().getFirst().overrideConfiguration().orElseThrow();
        assertSame(supplier.credentials(), override.credentialsIdentityProvider().orElseThrow());
    }

    @Test
    void eachTargetIsResolvedSeparately() {
        store.put(ORDERS, OBJECT_KEY, "a".getBytes(StandardCharsets.UTF_8));
        store.put(PAYMENTS, OBJECT_KEY, "b".getBytes(StandardCharsets.UTF_8));

        assertEquals(2, supplier.clientRequests().size());
        assertEquals(PAYMENTS_ACCOUNT_ID, supplier.client().putRequests().get(1).expectedBucketOwner());
        assertEquals(PAYMENTS_BUCKET, supplier.client().putRequests().get(1).bucket());
    }

    @Test
    void missingObjectFailsGetWithNotFound() {
        supplier.client().failGet(NoSuchKeyException.builder().build());

        assertEquals(Reason.NOT_FOUND, reasonOf(store.get(ORDERS, OBJECT_KEY, MAX_BYTES)));
    }

    @Test
    void unavailableStoreFailsPutRetriably() {
        supplier.client().failPut(S3Exception.builder()
                .statusCode(HttpStatusCode.SERVICE_UNAVAILABLE)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("SlowDown").build())
                .build());

        assertEquals(Reason.THROTTLED_OR_UNAVAILABLE, reasonOf(store.put(ORDERS, OBJECT_KEY, ANY_VALUE)));
    }

    @Test
    void deniedAccessFailsGetWithAccessDenied() {
        supplier.client().failGet(S3Exception.builder()
                .statusCode(HttpStatusCode.FORBIDDEN)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build())
                .build());

        assertEquals(Reason.ACCESS_DENIED, reasonOf(store.get(ORDERS, OBJECT_KEY, MAX_BYTES)));
    }

    @Test
    void failureToBuildAClientFailsTheStageInsteadOfThrowing() {
        supplier.failClientLookup(SdkClientException.create("no credentials configured"));

        var putStage = store.put(ORDERS, OBJECT_KEY, ANY_VALUE);
        var getStage = store.get(ORDERS, OBJECT_KEY, MAX_BYTES);

        assertEquals(Reason.OTHER, reasonOf(putStage));
        assertEquals(Reason.OTHER, reasonOf(getStage));
    }

    @Test
    void closedStoreRefusesOperationsWithoutCallingS3() {
        store.close();

        assertEquals(Reason.OTHER, reasonOf(store.put(ORDERS, OBJECT_KEY, ANY_VALUE)));
        assertEquals(Reason.OTHER, reasonOf(store.get(ORDERS, OBJECT_KEY, MAX_BYTES)));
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
        assertThrows(NullPointerException.class, () -> store.put(null, OBJECT_KEY, ANY_VALUE));
        assertThrows(NullPointerException.class, () -> store.get(null, OBJECT_KEY, MAX_BYTES));
    }

    @Test
    void rejectsNullValue() {
        assertThrows(NullPointerException.class, () -> store.put(ORDERS, OBJECT_KEY, null));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "\t"})
    void rejectsBlankObjectKey(String objectKey) {
        assertThrows(IllegalArgumentException.class, () -> store.put(ORDERS, objectKey, ANY_VALUE));
        assertThrows(IllegalArgumentException.class, () -> store.get(ORDERS, objectKey, MAX_BYTES));
    }

    @Test
    void rejectsAnObjectLargerThanTheRecordClaims() {
        supplier.client().storedObject(new byte[OVERSIZED_OBJECT]);

        var failure = failureOf(store.get(ORDERS, OBJECT_KEY, SMALL_LIMIT));

        assertEquals(Reason.OTHER, failure.reason(),
                "an oversized object is a storage problem, not a record the consumer should disown");
    }

    @Test
    void rejectsAnObjectThatUnderstatesItsLength() {
        supplier.client().storedObject(new byte[OVERSIZED_OBJECT]);
        supplier.client().declaredContentLength((long) SMALL_LIMIT);

        assertEquals(Reason.OTHER, reasonOf(store.get(ORDERS, OBJECT_KEY, SMALL_LIMIT)),
                "the bound is enforced on the bytes as they arrive, not on what the response claims");
    }

    @Test
    void acceptsAnObjectExactlyAtTheLimit() {
        var stored = new byte[SMALL_LIMIT];
        supplier.client().storedObject(stored);

        assertArrayEquals(stored, join(store.get(ORDERS, OBJECT_KEY, stored.length)));
    }

    @Test
    void theOversizeFailureNamesNeitherTheKeyNorTheBucket() {
        supplier.client().storedObject(new byte[SMALL_LIMIT]);

        var message = failureOf(store.get(ORDERS, OBJECT_KEY, SMALL_LIMIT / 2)).getMessage();

        assertFalse(message.contains(OBJECT_KEY));
        assertFalse(message.contains(ORDERS_BUCKET));
        assertTrue(message.contains(ORDERS_STORAGE_ID), "operators still need the storage id");
    }

    @Test
    void rejectsANegativeSizeLimit() {
        assertThrows(IllegalArgumentException.class, () -> store.get(ORDERS, OBJECT_KEY, -1));
    }

    @Test
    void storeDoesNotExposeADeleteOperation() {
        var hasDelete = Arrays.stream(S3Store.class.getDeclaredMethods())
                .anyMatch(method -> method.getName().toLowerCase(Locale.ROOT).contains("delete"));

        assertFalse(hasDelete,
                "object lifetime belongs to the bucket lifecycle rule, never to the filter (ADR 0005)");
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
