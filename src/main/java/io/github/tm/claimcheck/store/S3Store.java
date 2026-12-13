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
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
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
 * <p>A download is buffered in memory. The filter rejects an envelope whose declared
 * {@code originalSize} exceeds {@code maxValueBytes} before calling {@link #get}, so a record
 * cannot ask this store for an arbitrarily large object; an object in the bucket that is larger
 * than its key's content implies is still read in full, and then fails the filter's size and
 * digest check.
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
            var credentials = clients.credentialsFor(target);
            var request = PutObjectRequest.builder()
                    .bucket(target.bucketName())
                    .key(objectKey)
                    .expectedBucketOwner(target.accountId())
                    .contentLength((long) value.length)
                    .overrideConfiguration(override -> override.credentialsProvider(credentials))
                    .build();
            return clients.clientFor(target)
                    .putObject(request, AsyncRequestBody.fromBytes(value))
                    .<Void>thenApply(response -> null)
                    .exceptionallyCompose(error -> failed("put", target, error));
        } catch (RuntimeException e) {
            return failed("put", target, e);
        }
    }

    @Override
    public CompletionStage<byte[]> get(StorageTarget target, String objectKey) {
        Objects.requireNonNull(target, "target");
        requireObjectKey(objectKey);
        if (closed.get()) {
            return closedStage();
        }
        try {
            var credentials = clients.credentialsFor(target);
            var request = GetObjectRequest.builder()
                    .bucket(target.bucketName())
                    .key(objectKey)
                    .expectedBucketOwner(target.accountId())
                    .overrideConfiguration(override -> override.credentialsProvider(credentials))
                    .build();
            return clients.clientFor(target)
                    .getObject(request, AsyncResponseTransformer.toBytes())
                    .thenApply(bytes -> bytes.asByteArray())
                    .exceptionallyCompose(error -> failed("get", target, error));
        } catch (RuntimeException e) {
            return failed("get", target, e);
        }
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

    private static void requireObjectKey(String objectKey) {
        if (objectKey == null || objectKey.isBlank()) {
            throw new IllegalArgumentException("objectKey must not be blank");
        }
    }
}
