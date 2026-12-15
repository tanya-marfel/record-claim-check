/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Test double for {@link S3ClientSupplier} that records the requests {@link S3Store} builds and
 * answers them without AWS credentials or a network.
 *
 * <p>Service client interfaces in the AWS SDK declare their operations as {@code default} methods,
 * so the fake client overrides only the two operations the store calls.
 *
 * <p>Access is always already available here, so the stage this returns is complete and the store
 * runs on the calling thread. Creation that has to wait is {@link S3ClientsTest}'s subject.
 */
final class FakeS3ClientSupplier implements S3ClientSupplier {

    private final FakeS3AsyncClient client = new FakeS3AsyncClient();
    private final IdentityProvider<AwsCredentialsIdentity> credentials =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("test-access-key", "test-secret-key"));

    private final List<StorageTarget> accessRequests = new ArrayList<>();

    private boolean closed;
    private RuntimeException lookupFailure;
    private RuntimeException creationFailure;

    @Override
    public CompletionStage<S3Access> accessFor(StorageTarget target) {
        accessRequests.add(target);
        if (lookupFailure != null) {
            throw lookupFailure;
        }
        if (creationFailure != null) {
            return CompletableFuture.failedFuture(creationFailure);
        }
        return CompletableFuture.completedFuture(new S3Access(client, credentials));
    }

    @Override
    public void close() {
        closed = true;
    }

    boolean isClosed() {
        return closed;
    }

    FakeS3AsyncClient client() {
        return client;
    }

    IdentityProvider<AwsCredentialsIdentity> credentials() {
        return credentials;
    }

    List<StorageTarget> accessRequests() {
        return accessRequests;
    }

    /**
     * Fails the lookup on the calling thread, the way a closed or misconfigured supplier does
     * before it reaches an executor.
     */
    void failClientLookup(RuntimeException failure) {
        this.lookupFailure = failure;
    }

    /**
     * Fails the returned stage, the way creation on the builder executor does.
     */
    void failClientCreation(RuntimeException failure) {
        this.creationFailure = failure;
    }

    /**
     * Minimal {@link S3AsyncClient} double recording {@code putObject} and {@code getObject}.
     */
    static final class FakeS3AsyncClient implements S3AsyncClient {

        private final List<PutObjectRequest> putRequests = new ArrayList<>();
        private final List<GetObjectRequest> getRequests = new ArrayList<>();

        private byte[] lastPutBody;
        private byte[] storedObject = "stored-value".getBytes(StandardCharsets.UTF_8);
        private Long declaredContentLength;
        private Throwable putFailure;
        private Throwable getFailure;
        private boolean closed;

        @Override
        public CompletableFuture<PutObjectResponse> putObject(PutObjectRequest request, AsyncRequestBody body) {
            putRequests.add(request);
            lastPutBody = drain(body);
            if (putFailure != null) {
                return CompletableFuture.failedFuture(putFailure);
            }
            return CompletableFuture.completedFuture(PutObjectResponse.builder().build());
        }

        @Override
        public <ReturnT> CompletableFuture<ReturnT> getObject(
                GetObjectRequest request,
                AsyncResponseTransformer<GetObjectResponse, ReturnT> transformer
        ) {
            getRequests.add(request);
            if (getFailure != null) {
                return CompletableFuture.failedFuture(getFailure);
            }
            return streamStoredObjectThrough(transformer);
        }

        /**
         * Drives the transformer the way the SDK does, so the store's own streaming collector runs
         * rather than being bypassed by a pre-assembled result.
         */
        private <ReturnT> CompletableFuture<ReturnT> streamStoredObjectThrough(
                AsyncResponseTransformer<GetObjectResponse, ReturnT> transformer
        ) {
            var future = transformer.prepare();
            var declared = declaredContentLength != null ? declaredContentLength : (long) storedObject.length;
            transformer.onResponse(GetObjectResponse.builder().contentLength(declared).build());
            transformer.onStream(AsyncRequestBody.fromBytes(storedObject));
            return future;
        }

        @Override
        public String serviceName() {
            return S3AsyncClient.SERVICE_NAME;
        }

        @Override
        public void close() {
            closed = true;
        }

        List<PutObjectRequest> putRequests() {
            return putRequests;
        }

        List<GetObjectRequest> getRequests() {
            return getRequests;
        }

        byte[] lastPutBody() {
            return lastPutBody;
        }

        boolean isClosed() {
            return closed;
        }

        void storedObject(byte[] bytes) {
            this.storedObject = bytes;
        }

        /**
         * Makes the response understate the object's size, as a tampered or stale object would.
         */
        void declaredContentLength(Long contentLength) {
            this.declaredContentLength = contentLength;
        }

        void failPut(Throwable failure) {
            this.putFailure = failure;
        }

        void failGet(Throwable failure) {
            this.getFailure = failure;
        }

        private static byte[] drain(AsyncRequestBody body) {
            var collected = new java.io.ByteArrayOutputStream();
            body.subscribe(buffer -> {
                var chunk = new byte[buffer.remaining()];
                buffer.get(chunk);
                collected.writeBytes(chunk);
            }).toCompletableFuture().join();
            return collected.toByteArray();
        }
    }
}
