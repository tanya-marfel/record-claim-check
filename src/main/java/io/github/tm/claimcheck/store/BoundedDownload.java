/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import software.amazon.awssdk.core.async.SdkPublisher;

import io.github.tm.claimcheck.spi.ObjectStoreException;

/**
 * Collects a streamed object body into a byte array, refusing to buffer more than the caller
 * allows (ADR 0010).
 *
 * <p>The claim-check envelope in the record states the payload's size, and the filter has already
 * checked that size against {@code maxValueBytes}. The object in the bucket, however, is whatever
 * is stored under that key: it may be larger than the envelope claims, through a stale overwrite
 * or a tampered bucket. Buffering the whole response before comparing lengths would let such an
 * object exhaust proxy memory, so the limit is applied to the bytes as they arrive and the
 * subscription is cancelled as soon as it is passed.
 *
 * <p>One element is requested at a time, so at most a single chunk is in flight beyond what has
 * been accumulated, and the accumulated bytes never exceed {@code maxBytes}.
 */
final class BoundedDownload {

    /** Starting buffer size when the response does not declare a content length. */
    private static final int DEFAULT_INITIAL_CAPACITY = 8 * 1024;

    private BoundedDownload() {
    }

    /**
     * Subscribes to {@code body} and completes with its bytes, or completes exceptionally with
     * {@code tooLarge} when the object exceeds {@code maxBytes}.
     *
     * @param contentLength the length the response declares, or {@code null} when it declares none
     */
    static CompletableFuture<byte[]> collect(
            SdkPublisher<ByteBuffer> body,
            Long contentLength,
            long maxBytes,
            Supplier<ObjectStoreException> tooLarge
    ) {
        var result = new CompletableFuture<byte[]>();
        collectInto(body, contentLength, maxBytes, tooLarge, result);
        return result;
    }

    /**
     * Subscribes to {@code body} and completes {@code result} with its bytes, or completes it
     * exceptionally with {@code tooLarge} when the object exceeds {@code maxBytes}.
     *
     * <p>Completing {@code result} elsewhere, which is what the SDK does when it abandons a call
     * on a timeout, stops the collection: the subscription is cancelled at the next chunk rather
     * than filling a buffer for a request whose outcome is already decided.
     *
     * @param contentLength the length the response declares, or {@code null} when it declares none
     */
    static void collectInto(
            SdkPublisher<ByteBuffer> body,
            Long contentLength,
            long maxBytes,
            Supplier<ObjectStoreException> tooLarge,
            CompletableFuture<byte[]> result
    ) {
        Objects.requireNonNull(body, "body");
        Objects.requireNonNull(tooLarge, "tooLarge");
        Objects.requireNonNull(result, "result");
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must not be negative");
        }
        if (contentLength != null && contentLength > maxBytes) {
            rejectWithoutBuffering(body, tooLarge, result);
            return;
        }
        var declared = contentLength == null ? DEFAULT_INITIAL_CAPACITY : contentLength;
        var initialCapacity = (int) Math.max(0, Math.min(declared, maxBytes));
        body.subscribe(new BoundedCollector(maxBytes, initialCapacity, tooLarge, result));
    }

    /**
     * Rejects before a single byte is buffered: the body is cancelled rather than drained.
     */
    private static void rejectWithoutBuffering(
            SdkPublisher<ByteBuffer> body,
            Supplier<ObjectStoreException> tooLarge,
            CompletableFuture<byte[]> result
    ) {
        body.subscribe(new CancellingSubscriber());
        result.completeExceptionally(tooLarge.get());
    }

    /**
     * Accumulates chunks until the body completes, cancelling as soon as {@code maxBytes} is passed.
     *
     * <p>The first outcome wins. A cancelled subscription may still report the cancellation as an
     * error after the oversize failure has completed the result, and completing it a second time
     * has no effect.
     */
    private static final class BoundedCollector implements Subscriber<ByteBuffer> {

        private final long maxBytes;
        private final Supplier<ObjectStoreException> tooLarge;
        private final CompletableFuture<byte[]> result;
        private final ByteArrayOutputStream buffer;
        private final AtomicBoolean cancelled = new AtomicBoolean(false);

        private Subscription subscription;
        private long received;

        private BoundedCollector(
                long maxBytes,
                int initialCapacity,
                Supplier<ObjectStoreException> tooLarge,
                CompletableFuture<byte[]> result
        ) {
            this.maxBytes = maxBytes;
            this.tooLarge = tooLarge;
            this.result = result;
            this.buffer = new ByteArrayOutputStream(initialCapacity);
        }

        @Override
        public void onSubscribe(Subscription subscription) {
            this.subscription = subscription;
            subscription.request(1);
        }

        @Override
        public void onNext(ByteBuffer chunk) {
            if (cancelled.get()) {
                return;
            }
            if (result.isDone()) {
                cancelOnce();
                return;
            }
            var length = chunk.remaining();
            if (received + length > maxBytes) {
                if (cancelOnce()) {
                    result.completeExceptionally(tooLarge.get());
                }
                return;
            }
            received += length;
            var bytes = new byte[length];
            chunk.get(bytes);
            buffer.write(bytes, 0, length);
            subscription.request(1);
        }

        @Override
        public void onError(Throwable error) {
            result.completeExceptionally(error);
        }

        @Override
        public void onComplete() {
            result.complete(buffer.toByteArray());
        }

        /**
         * Cancels the subscription unless it is already cancelled, reporting whether this call was
         * the one that did it, so that only one outcome is recorded.
         */
        private boolean cancelOnce() {
            if (cancelled.compareAndSet(false, true)) {
                subscription.cancel();
                return true;
            }
            return false;
        }
    }

    /**
     * Cancels the body without reading it, used when the declared length already exceeds the limit.
     * Every later signal is ignored: nothing is accumulated, and the caller has already reported
     * the oversize rejection.
     */
    private static final class CancellingSubscriber implements Subscriber<ByteBuffer> {

        @Override
        public void onSubscribe(Subscription subscription) {
            subscription.cancel();
        }

        @Override
        public void onNext(ByteBuffer chunk) {
        }

        @Override
        public void onError(Throwable error) {
        }

        @Override
        public void onComplete() {
        }
    }
}
