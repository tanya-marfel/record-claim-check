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
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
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

    @ParameterizedTest
    @MethodSource("objectsWithinTheLimit")
    void collectsEveryByteOfAnObjectWithinTheLimit(byte[] data, int chunkSize, Long declaredLength, long limit) {
        var body = new RecordingBody(data, chunkSize);

        var result = collect(body, declaredLength, limit);

        assertArrayEquals(data, result.join());
        assertFalse(body.cancelled, "a body that fits is read to completion, never cancelled");
    }

    static Stream<Arguments> objectsWithinTheLimit() {
        var severalChunks = bytes(OBJECT_OF_PARTIAL_CHUNKS);
        var oneChunk = bytes(CHUNK);
        return Stream.of(
                Arguments.argumentSet("several chunks, the last one partial",
                        severalChunks, CHUNK, (long) severalChunks.length, (long) LIMIT),
                Arguments.argumentSet("exactly at the limit, in chunks that do not divide it",
                        oneChunk, UNALIGNED_CHUNK, (long) oneChunk.length, (long) oneChunk.length),
                Arguments.argumentSet("an empty object",
                        new byte[0], CHUNK, 0L, (long) CHUNK),
                Arguments.argumentSet("a response that declares no content length",
                        severalChunks, CHUNK / 2, NO_DECLARED_LENGTH, (long) LIMIT));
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

    @ParameterizedTest
    @MethodSource("objectsThatGrowPastTheLimit")
    void cancelsAnObjectThatGrowsPastTheLimit(byte[] data, int chunkSize, Long declaredLength, long limit) {
        var body = new RecordingBody(data, chunkSize);

        var result = collect(body, declaredLength, limit);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.cancelled);
        assertTrue(body.deliveredBytes() <= limit + chunkSize,
                "at most the limit plus the chunk that crossed it is ever held: " + body.deliveredBytes());
    }

    static Stream<Arguments> objectsThatGrowPastTheLimit() {
        var limit = 2L * CHUNK;
        return Stream.of(
                Arguments.argumentSet("a declared length that understates the object",
                        bytes(64 * CHUNK), CHUNK, limit, limit),
                Arguments.argumentSet("no declared length",
                        bytes(16 * CHUNK), CHUNK / 2, NO_DECLARED_LENGTH, (long) CHUNK));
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
