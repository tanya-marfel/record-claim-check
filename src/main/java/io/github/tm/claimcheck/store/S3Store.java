/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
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
 *
 * <p>Credentials are resolved before the client is called, and the client is handed an identity
 * that is already there. The SDK joins the identity future on the calling thread while it builds
 * the execution context, before the request reaches its timed asynchronous pipeline, so handing it
 * a provider that still has to resolve would block that thread until the credentials arrived: a
 * cached client would still stall a proxy event loop on a queued or refreshing resolution, which is
 * what the resolution was moved to its own executor to avoid (ADR 0007). It joins in more than one
 * place -- deriving the signer's credentials attribute and reading the provider's name into the
 * user agent both do it -- so this does not depend on which one runs first. Resolving first keeps
 * the wait on that executor, and bounds it: a resolution that does not arrive within
 * {@link #CREDENTIALS_TIMEOUT} fails the operation retriably rather than holding the call open,
 * since the SDK's own call timeout starts after this point and so never covered it.
 *
 * <p>The caller's timeout covers the whole operation. It bounds the wait for credentials too, and
 * what is left of it replaces both the client's call timeout and its attempt timeout on the
 * request, so the SDK aborts the transfer when it runs out and no earlier. A single transfer may
 * need all of that time, so an attempt on a stalled connection is not cut short to make room for
 * another one.
 */
final class S3Store implements ObjectStore {

    /**
     * Bounds the wait for credentials, so that a slow credential path fails the operation rather
     * than spending the whole of the caller's timeout before S3 is reached.
     */
    static final Duration CREDENTIALS_TIMEOUT = Duration.ofSeconds(10);

    private final S3ClientSupplier clients;
    private final Duration credentialsTimeout;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    S3Store(S3ClientSupplier clients) {
        this(clients, CREDENTIALS_TIMEOUT);
    }

    /**
     * Takes the credential deadline so that a test can watch it elapse without waiting
     * {@link #CREDENTIALS_TIMEOUT}. Production uses the single-argument constructor.
     */
    S3Store(S3ClientSupplier clients, Duration credentialsTimeout) {
        this.clients = Objects.requireNonNull(clients, "clients");
        this.credentialsTimeout = Objects.requireNonNull(credentialsTimeout, "credentialsTimeout");
    }

    @Override
    public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value, Duration timeout) {
        Objects.requireNonNull(target, "target");
        requireObjectKey(objectKey);
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(timeout, "timeout");
        return execute(S3Operation.PUT, target, timeout, (client, signedAndTimed) -> {
            var request = PutObjectRequest.builder()
                    .bucket(target.bucketName())
                    .key(objectKey)
                    .expectedBucketOwner(target.accountId())
                    .contentLength((long) value.length)
                    .overrideConfiguration(signedAndTimed)
                    .build();
            return client.putObject(request, AsyncRequestBody.fromBytes(value))
                    .<Void>thenApply(response -> null);
        });
    }

    @Override
    public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes, Duration timeout) {
        Objects.requireNonNull(target, "target");
        requireObjectKey(objectKey);
        BoundedDownload.requireNonNegative(maxBytes);
        Objects.requireNonNull(timeout, "timeout");
        return execute(S3Operation.GET, target, timeout, (client, signedAndTimed) -> {
            var request = GetObjectRequest.builder()
                    .bucket(target.bucketName())
                    .key(objectKey)
                    .expectedBucketOwner(target.accountId())
                    .overrideConfiguration(signedAndTimed)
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
    private <T> CompletionStage<T> execute(
            S3Operation operation, StorageTarget target, Duration timeout, Request<T> request) {
        if (closed.get()) {
            return closedStage();
        }
        long started = System.nanoTime();
        try {
            var client = clients.clientFor(target);
            var credentials = clients.credentialsFor(target);
            return resolvedIdentity(credentials, shorterOf(credentialsTimeout, timeLeft(timeout, started)))
                    .thenCompose(identity -> send(client, identity, timeLeft(timeout, started), request))
                    .exceptionallyCompose(error -> failed(operation, target, error));
        } catch (RuntimeException e) {
            return failed(operation, target, e);
        }
    }

    /**
     * The SDK reads a call timeout of zero milliseconds as no timeout, so a request with less than
     * one millisecond left is not sent.
     */
    private static <T> CompletableFuture<T> send(
            S3AsyncClient client,
            AwsCredentialsIdentity identity,
            Duration timeLeft,
            Request<T> request
    ) {
        if (timeLeft.toMillis() <= 0) {
            return CompletableFuture.failedFuture(new TimeoutException("no time left to send the request"));
        }
        var credentials = new ResolvedIdentity(identity);
        return request.send(client, override -> override
                .credentialsProvider(credentials)
                .apiCallTimeout(timeLeft)
                .apiCallAttemptTimeout(timeLeft));
    }

    private static Duration timeLeft(Duration timeout, long startedNanos) {
        return timeout.minusNanos(System.nanoTime() - startedNanos);
    }

    private static Duration shorterOf(Duration first, Duration second) {
        return first.compareTo(second) <= 0 ? first : second;
    }

    /**
     * Resolves {@code credentials} off the calling thread and bounds the wait. The stage completes
     * on whichever thread the provider resolved on, so the request that follows is sent from there
     * rather than from a proxy event loop, and an already-resolved provider costs nothing.
     */
    private static CompletableFuture<AwsCredentialsIdentity> resolvedIdentity(
            IdentityProvider<AwsCredentialsIdentity> credentials, Duration wait
    ) {
        var resolution = credentials.resolveIdentity(ResolveIdentityRequest.builder().build());
        return resolution
                .thenApply(AwsCredentialsIdentity.class::cast)
                .orTimeout(wait.toMillis(), TimeUnit.MILLISECONDS)
                .whenComplete((identity, error) -> {
                    if (error != null) {
                        resolution.cancel(false);
                    }
                });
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

    /**
     * Hands the SDK credentials it already has, so that every join of the identity future on the
     * calling thread finds it complete and returns at once.
     *
     * <p>{@code toString()} is overridden because a record would otherwise render the identity,
     * and {@code AwsSessionCredentials.toString()} carries the access key id and the account id.
     * The attached provider reaches SDK logs and failure messages, so rendering it would put
     * credential identifiers somewhere this repository keeps them out of.
     */
    private record ResolvedIdentity(AwsCredentialsIdentity identity)
            implements IdentityProvider<AwsCredentialsIdentity> {

        @Override
        public Class<AwsCredentialsIdentity> identityType() {
            return AwsCredentialsIdentity.class;
        }

        @Override
        public CompletableFuture<? extends AwsCredentialsIdentity> resolveIdentity(ResolveIdentityRequest request) {
            return CompletableFuture.completedFuture(identity);
        }

        @Override
        public String toString() {
            return "ResolvedIdentity";
        }
    }

    @FunctionalInterface
    private interface Request<T> {

        CompletableFuture<T> send(
                S3AsyncClient client, Consumer<AwsRequestOverrideConfiguration.Builder> signedAndTimed);
    }
}
