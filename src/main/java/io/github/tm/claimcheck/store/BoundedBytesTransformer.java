/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import io.github.tm.claimcheck.spi.ObjectStoreException;

/**
 * Collects a {@code GetObject} body into a bounded byte array, keeping the SDK's call timers
 * running until the whole body has arrived (ADR 0007, ADR 0010).
 *
 * <p>The SDK applies {@code apiCallTimeout} and {@code apiCallAttemptTimeout} to the future a
 * transformer returns from {@link #prepare()}. {@code AsyncResponseTransformer.toPublisher()}
 * completes that future the moment the publisher is handed over, before a single body byte is
 * read, which stops both timers at the response headers and leaves a trickling body free to hold
 * the fetch and its buffer open for as long as the connection lasts. This transformer completes
 * its future only once the body has been collected, so the configured budget covers the transfer
 * and a stalled download is abandoned rather than waited on.
 *
 * <p>The SDK calls {@link #prepare()} once per attempt, so the buffer and the result are created
 * there and a retry starts from nothing.
 */
final class BoundedBytesTransformer implements AsyncResponseTransformer<GetObjectResponse, byte[]> {

    private final long maxBytes;
    private final Supplier<ObjectStoreException> tooLarge;

    private volatile CompletableFuture<byte[]> result;
    private volatile Long contentLength;

    BoundedBytesTransformer(long maxBytes, Supplier<ObjectStoreException> tooLarge) {
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must not be negative");
        }
        this.maxBytes = maxBytes;
        this.tooLarge = Objects.requireNonNull(tooLarge, "tooLarge");
    }

    @Override
    public CompletableFuture<byte[]> prepare() {
        var attempt = new CompletableFuture<byte[]>();
        this.contentLength = null;
        this.result = attempt;
        return attempt;
    }

    @Override
    public void onResponse(GetObjectResponse response) {
        this.contentLength = response == null ? null : response.contentLength();
    }

    @Override
    public void onStream(SdkPublisher<ByteBuffer> body) {
        BoundedDownload.collectInto(body, contentLength, maxBytes, tooLarge, result);
    }

    /**
     * Reports a failure the SDK raised for the call itself, a timeout or an aborted connection for
     * example. Completing the result also stops the collector, which cancels its subscription at
     * the next chunk rather than buffering a body nobody is waiting for.
     */
    @Override
    public void exceptionOccurred(Throwable error) {
        result.completeExceptionally(error);
    }
}
