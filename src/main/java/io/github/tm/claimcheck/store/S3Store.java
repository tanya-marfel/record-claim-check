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
import java.util.function.Consumer;

import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.services.s3.S3AsyncClient;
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
        return execute(S3Operation.PUT, target, (client, credentials) -> {
            var request = PutObjectRequest.builder()
                    .bucket(target.bucketName())
                    .key(objectKey)
                    .expectedBucketOwner(target.accountId())
                    .contentLength((long) value.length)
                    .overrideConfiguration(signedWith(credentials))
                    .build();
            return client.putObject(request, AsyncRequestBody.fromBytes(value))
                    .<Void>thenApply(response -> null);
        });
    }

    @Override
    public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes) {
        Objects.requireNonNull(target, "target");
        requireObjectKey(objectKey);
        BoundedDownload.requireNonNegative(maxBytes);
        return execute(S3Operation.GET, target, (client, credentials) -> {
            var request = GetObjectRequest.builder()
                    .bucket(target.bucketName())
                    .key(objectKey)
                    .expectedBucketOwner(target.accountId())
                    .overrideConfiguration(signedWith(credentials))
                    .build();
            var body = new BoundedBytesTransformer(
                    maxBytes, () -> S3Failures.storedObjectTooLarge(target, maxBytes));
            return client.getObject(request, body);
        });
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            clients.close();
        }
    }

    /**
     * Sends {@code request} to {@code target}'s client with that target's credentials, and reports
     * any failure, thrown or asynchronous, as an {@link ObjectStoreException}.
     */
    private <T> CompletionStage<T> execute(S3Operation operation, StorageTarget target, Request<T> request) {
        if (closed.get()) {
            return closedStage();
        }
        try {
            var credentials = clients.credentialsFor(target);
            return request.send(clients.clientFor(target), credentials)
                    .exceptionallyCompose(error -> failed(operation, target, error));
        } catch (RuntimeException e) {
            return failed(operation, target, e);
        }
    }

    private static Consumer<AwsRequestOverrideConfiguration.Builder> signedWith(
            IdentityProvider<AwsCredentialsIdentity> credentials
    ) {
        return override -> override.credentialsProvider(credentials);
    }

    private static <T> CompletableFuture<T> failed(S3Operation operation, StorageTarget target, Throwable error) {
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

    @FunctionalInterface
    private interface Request<T> {

        CompletableFuture<T> send(S3AsyncClient client, IdentityProvider<AwsCredentialsIdentity> credentials);
    }
}
