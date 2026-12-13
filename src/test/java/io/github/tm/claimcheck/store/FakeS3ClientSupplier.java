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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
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
 */
final class FakeS3ClientSupplier implements S3ClientSupplier {

    private final FakeS3AsyncClient client = new FakeS3AsyncClient();
    private final IdentityProvider<AwsCredentialsIdentity> credentials =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("test-access-key", "test-secret-key"));

    private final List<StorageTarget> clientRequests = new ArrayList<>();
    private final List<StorageTarget> credentialRequests = new ArrayList<>();

    private boolean closed;
    private RuntimeException clientFailure;

    @Override
    public S3AsyncClient clientFor(StorageTarget target) {
        clientRequests.add(target);
        if (clientFailure != null) {
            throw clientFailure;
        }
        return client;
    }

    @Override
    public IdentityProvider<AwsCredentialsIdentity> credentialsFor(StorageTarget target) {
        credentialRequests.add(target);
        if (clientFailure != null) {
            throw clientFailure;
        }
        return credentials;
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

    List<StorageTarget> clientRequests() {
        return clientRequests;
    }

    List<StorageTarget> credentialRequests() {
        return credentialRequests;
    }

    void failClientLookup(RuntimeException failure) {
        this.clientFailure = failure;
    }

    /**
     * Minimal {@link S3AsyncClient} double recording {@code putObject} and {@code getObject}.
     */
    static final class FakeS3AsyncClient implements S3AsyncClient {

        private final List<PutObjectRequest> putRequests = new ArrayList<>();
        private final List<GetObjectRequest> getRequests = new ArrayList<>();

        private byte[] lastPutBody;
        private byte[] storedObject = "stored-value".getBytes(StandardCharsets.UTF_8);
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
        @SuppressWarnings("unchecked")
        public <ReturnT> CompletableFuture<ReturnT> getObject(
                GetObjectRequest request,
                AsyncResponseTransformer<GetObjectResponse, ReturnT> transformer
        ) {
            getRequests.add(request);
            if (getFailure != null) {
                return CompletableFuture.failedFuture(getFailure);
            }
            // S3Store always asks for AsyncResponseTransformer.toBytes(); streaming behaviour is
            // covered by the LocalStack integration test rather than re-implemented here.
            var response = GetObjectResponse.builder().contentLength((long) storedObject.length).build();
            return CompletableFuture.completedFuture(
                    (ReturnT) ResponseBytes.fromByteArray(response, storedObject));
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
