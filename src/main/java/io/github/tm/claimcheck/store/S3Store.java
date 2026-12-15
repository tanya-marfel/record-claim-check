/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Non-blocking AWS SDK v2 {@link ObjectStore} (ADR 0007).
 *
 * <p>Every call sends the account id taken from the mapping's {@code roleArn} as the expected
 * bucket owner, so a request against a bucket that has moved to another account fails rather than
 * reading or writing the wrong account's data (ADR 0009). Credentials come from the role the
 * mapping names and are attached per request.
 *
 * <p>There is deliberately no delete operation: object lifetime is the bucket's lifecycle rule
 * (ADR 0005).
 *
 * <p>Clients and credentials are asked for as a stage rather than fetched directly, because the
 * first request for a region or topic has to build them and that must not happen on the calling
 * thread (ADR 0007). Once they are cached the stage is already complete, so a warm request issues
 * its S3 call without leaving the thread it arrived on.
 *
 * <p>A download is buffered in memory, bounded by the {@code maxBytes} the caller passes: the
 * response body is streamed and the subscription cancelled as soon as more bytes arrive than the
 * record's envelope claims, so an object larger than the record describes is never read in full
 * (ADR 0010). The filter has already rejected an envelope whose {@code originalSize} exceeds
 * {@code maxValueBytes}, which bounds {@code maxBytes} itself. Collection runs inside a
 * {@link BoundedBytesTransformer} so that the client's call timeout covers the transfer rather
 * than stopping at the response headers.
 */
final class S3Store implements ObjectStore {

    private final S3ClientSupplier clients;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    S3Store(S3ClientSupplier clients) {
        this.clients = Objects.requireNonNull(clients, "clients");
    }

    @Override
    public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value) {
        Objects.requireNonNull(target, "target");
        requireObjectKey(objectKey);
        Objects.requireNonNull(value, "value");
        if (closed.get()) {
            return closedStage();
        }
        try {
            return clients.accessFor(target)
                    .thenCompose(access -> upload(access, target, objectKey, value))
                    .exceptionallyCompose(error -> failed("put", target, error));
        } catch (RuntimeException e) {
            return failed("put", target, e);
        }
    }

    @Override
    public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes) {
        Objects.requireNonNull(target, "target");
        requireObjectKey(objectKey);
        requireMaxBytes(maxBytes);
        if (closed.get()) {
            return closedStage();
        }
        try {
            return clients.accessFor(target)
                    .thenCompose(access -> download(access, target, objectKey, maxBytes))
                    .exceptionallyCompose(error -> failed("get", target, error));
        } catch (RuntimeException e) {
            return failed("get", target, e);
        }
    }

    private static CompletionStage<Void> upload(
            S3Access access,
            StorageTarget target,
            String objectKey,
            byte[] value
    ) {
        var request = PutObjectRequest.builder()
                .bucket(target.bucketName())
                .key(objectKey)
                .expectedBucketOwner(target.accountId())
                .contentLength((long) value.length)
                .overrideConfiguration(override -> override.credentialsProvider(access.credentials()))
                .build();
        return access.client()
                .putObject(request, AsyncRequestBody.fromBytes(value))
                .thenApply(response -> null);
    }

    private static CompletionStage<byte[]> download(
            S3Access access,
            StorageTarget target,
            String objectKey,
            long maxBytes
    ) {
        var request = GetObjectRequest.builder()
                .bucket(target.bucketName())
                .key(objectKey)
                .expectedBucketOwner(target.accountId())
                .overrideConfiguration(override -> override.credentialsProvider(access.credentials()))
                .build();
        return access.client()
                .getObject(request, new BoundedBytesTransformer(maxBytes, () -> oversized(target, maxBytes)));
    }

    /**
     * Reports an object larger than the record's envelope claims. It is not {@code NOT_FOUND}:
     * the fetch path turns that reason into {@code CORRUPT_MESSAGE} for the consumer, and an
     * oversized object is an operational problem with storage, not a record the broker should
     * disown (ADR 0004).
     */
    private static ObjectStoreException oversized(StorageTarget target, long maxBytes) {
        return new ObjectStoreException(
                Reason.OTHER,
                "S3 get failed reason=%s stored object exceeds maxBytes=%d %s"
                        .formatted(Reason.OTHER, maxBytes, target));
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            clients.close();
        }
    }

    private static <T> CompletableFuture<T> failed(String operation, StorageTarget target, Throwable error) {
        return CompletableFuture.failedFuture(S3Failures.toObjectStoreException(operation, target, error));
    }

    private static <T> CompletableFuture<T> closedStage() {
        return CompletableFuture.failedFuture(
                new ObjectStoreException(Reason.OTHER, "S3 object store is closed"));
    }

    private static void requireMaxBytes(long maxBytes) {
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must not be negative");
        }
    }

    private static void requireObjectKey(String objectKey) {
        if (objectKey == null || objectKey.isBlank()) {
            throw new IllegalArgumentException("objectKey must not be blank");
        }
    }
}
