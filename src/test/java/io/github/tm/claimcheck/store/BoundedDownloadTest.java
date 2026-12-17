/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import software.amazon.awssdk.core.async.SdkPublisher;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedDownloadTest {

    private static final ObjectStoreException TOO_LARGE =
            new ObjectStoreException(Reason.OTHER, "stored object exceeds maxBytes");

    private static final int CHUNK = 1024;
    private static final int LIMIT = 8 * CHUNK;
    private static final int OBJECT_OF_PARTIAL_CHUNKS = 4 * CHUNK + CHUNK / 2;
    private static final int UNALIGNED_CHUNK = 100;
    private static final Long NO_DECLARED_LENGTH = null;
    private static final int BYTE_PATTERN_PERIOD = 251;

    @Test
    void collectsEveryChunkOfAnObjectWithinTheLimit() {
        var data = bytes(OBJECT_OF_PARTIAL_CHUNKS);
        var body = new RecordingBody(data, CHUNK);

        var result = collect(body, data.length, LIMIT);

        assertArrayEquals(data, result.join());
        assertFalse(body.cancelled, "a body that fits is read to completion, never cancelled");
    }

    @Test
    void acceptsAnObjectExactlyAtTheLimit() {
        var data = bytes(CHUNK);
        var body = new RecordingBody(data, UNALIGNED_CHUNK);

        var result = collect(body, data.length, data.length);

        assertArrayEquals(data, result.join());
    }

    @Test
    void collectsAnEmptyObject() {
        var body = new RecordingBody(new byte[0], CHUNK);

        var result = collect(body, 0L, CHUNK);

        assertArrayEquals(new byte[0], result.join());
    }

    @Test
    void collectsWhenTheResponseDeclaresNoContentLength() {
        var data = bytes(OBJECT_OF_PARTIAL_CHUNKS);
        var body = new RecordingBody(data, CHUNK / 2);

        var result = collect(body, NO_DECLARED_LENGTH, LIMIT);

        assertArrayEquals(data, result.join());
    }

    @Test
    void rejectsADeclaredLengthOverTheLimitWithoutBufferingAnyBytes() {
        var hugeLength = 1000L * LIMIT;
        var body = new RecordingBody(bytes(CHUNK), CHUNK);

        var result = collect(body, hugeLength, CHUNK);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.delivered.isEmpty(), "no chunk is accepted once the declared length is too large");
        assertTrue(body.cancelled, "the body is cancelled rather than drained");
    }

    @Test
    void cancelsAnObjectThatGrowsPastTheLimitDespiteAnUnderstatedLength() {
        var limit = 2 * CHUNK;
        var body = new RecordingBody(bytes(64 * CHUNK), CHUNK);

        var result = collect(body, limit, limit);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.cancelled);
        assertTrue(body.deliveredBytes() <= limit + CHUNK,
                "at most the limit plus the chunk that crossed it is ever held: " + body.deliveredBytes());
    }

    @Test
    void cancelsWhenNoLengthIsDeclaredAndTheBodyRunsPastTheLimit() {
        var body = new RecordingBody(bytes(16 * CHUNK), CHUNK / 2);

        var result = collect(body, NO_DECLARED_LENGTH, CHUNK);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.cancelled);
    }

    @Test
    void propagatesAFailureRaisedByTheBody() {
        var failure = new IllegalStateException("connection reset");

        var result = collect(bodyFailingWith(failure), NO_DECLARED_LENGTH, CHUNK);

        assertSame(failure, failureOf(result));
    }

    @Test
    void rejectsANegativeLimit() {
        var body = new RecordingBody(new byte[0], CHUNK);

        assertThrows(IllegalArgumentException.class, () -> collect(body, 0L, -1));
    }

    @Test
    void requiresABodyAResultAndAFailureSupplier() {
        var body = new RecordingBody(new byte[0], CHUNK);
        var result = new CompletableFuture<byte[]>();

        assertThrows(NullPointerException.class,
                () -> BoundedDownload.collectInto(null, 0L, CHUNK, () -> TOO_LARGE, result));
        assertThrows(NullPointerException.class,
                () -> BoundedDownload.collectInto(body, 0L, CHUNK, null, result));
        assertThrows(NullPointerException.class,
                () -> BoundedDownload.collectInto(body, 0L, CHUNK, () -> TOO_LARGE, null));
    }

    @Test
    void aNegativeLimitIsRejectedByTheSharedCheck() {
        assertThrows(IllegalArgumentException.class, () -> BoundedDownload.requireNonNegative(-1));
        assertEquals(0, BoundedDownload.requireNonNegative(0), "zero is a usable limit");
    }

    private static CompletableFuture<byte[]> collect(SdkPublisher<ByteBuffer> body, long declaredLength, long limit) {
        return collect(body, Long.valueOf(declaredLength), limit);
    }

    private static CompletableFuture<byte[]> collect(
            SdkPublisher<ByteBuffer> body,
            Long declaredLength,
            long limit
    ) {
        var result = new CompletableFuture<byte[]>();
        BoundedDownload.collectInto(body, declaredLength, limit, () -> TOO_LARGE, result);
        return result;
    }

    private static Throwable failureOf(CompletableFuture<byte[]> result) {
        return assertThrows(CompletionException.class, result::join).getCause();
    }

    private static SdkPublisher<ByteBuffer> bodyFailingWith(Throwable failure) {
        return subscriber -> subscriber.onSubscribe(new Subscription() {
            @Override
            public void request(long n) {
                subscriber.onError(failure);
            }

            @Override
            public void cancel() {
            }
        });
    }

    private static byte[] bytes(int length) {
        var data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) (i % BYTE_PATTERN_PERIOD);
        }
        return data;
    }

    /**
     * Demand-respecting body that records what it delivered and whether it was cancelled.
     */
    private static final class RecordingBody implements SdkPublisher<ByteBuffer> {

        private final byte[] data;
        private final int chunkSize;
        private final List<Integer> delivered = new ArrayList<>();

        private boolean cancelled;

        private RecordingBody(byte[] data, int chunkSize) {
            this.data = data;
            this.chunkSize = chunkSize;
        }

        private int deliveredBytes() {
            return delivered.stream().mapToInt(Integer::intValue).sum();
        }

        @Override
        public void subscribe(Subscriber<? super ByteBuffer> subscriber) {
            subscriber.onSubscribe(new Emission(subscriber));
        }

        /**
         * Emits one chunk per unit of demand. A request made from inside {@code onNext} only adds
         * demand, which the drain already running picks up, rather than starting a nested drain.
         */
        private final class Emission implements Subscription {

            private final Subscriber<? super ByteBuffer> subscriber;
            private int offset;
            private long demand;
            private boolean draining;

            private Emission(Subscriber<? super ByteBuffer> subscriber) {
                this.subscriber = subscriber;
            }

            @Override
            public void request(long n) {
                demand += n;
                if (!draining) {
                    drain();
                }
            }

            @Override
            public void cancel() {
                cancelled = true;
            }

            private void drain() {
                draining = true;
                while (!cancelled && demand > 0 && offset < data.length) {
                    demand--;
                    var length = Math.min(chunkSize, data.length - offset);
                    var chunk = ByteBuffer.wrap(data, offset, length).slice();
                    offset += length;
                    delivered.add(length);
                    subscriber.onNext(chunk);
                }
                draining = false;
                if (!cancelled && offset >= data.length) {
                    subscriber.onComplete();
                }
            }
        }
    }
}
