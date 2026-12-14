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

    @Test
    void collectsEveryChunkOfAnObjectWithinTheLimit() {
        var data = bytes(5000);
        var body = new RecordingBody(data, 1024);

        var result = BoundedDownload.collect(body, (long) data.length, 8192, () -> TOO_LARGE);

        assertArrayEquals(data, result.join());
        assertFalse(body.cancelled, "a body that fits is read to completion, never cancelled");
    }

    @Test
    void acceptsAnObjectExactlyAtTheLimit() {
        var data = bytes(1024);
        var body = new RecordingBody(data, 100);

        var result = BoundedDownload.collect(body, (long) data.length, data.length, () -> TOO_LARGE);

        assertArrayEquals(data, result.join());
    }

    @Test
    void collectsAnEmptyObject() {
        var body = new RecordingBody(new byte[0], 1024);

        var result = BoundedDownload.collect(body, 0L, 1024, () -> TOO_LARGE);

        assertArrayEquals(new byte[0], result.join());
    }

    @Test
    void collectsWhenTheResponseDeclaresNoContentLength() {
        var data = bytes(3000);
        var body = new RecordingBody(data, 512);

        var result = BoundedDownload.collect(body, null, 8192, () -> TOO_LARGE);

        assertArrayEquals(data, result.join());
    }

    @Test
    void rejectsADeclaredLengthOverTheLimitWithoutBufferingAnyBytes() {
        var body = new RecordingBody(bytes(1_000_000), 8192);

        var result = BoundedDownload.collect(body, 1_000_000L, 1024, () -> TOO_LARGE);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.delivered.isEmpty(), "no chunk is accepted once the declared length is too large");
        assertTrue(body.cancelled, "the body is cancelled rather than drained");
    }

    @Test
    void cancelsAnObjectThatGrowsPastTheLimitDespiteAnUnderstatedLength() {
        var body = new RecordingBody(bytes(64 * 1024), 1024);

        var result = BoundedDownload.collect(body, 2048L, 2048, () -> TOO_LARGE);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.cancelled);
        assertTrue(body.deliveredBytes() <= 2048 + 1024,
                "at most the limit plus the chunk that crossed it is ever held: " + body.deliveredBytes());
    }

    @Test
    void cancelsWhenNoLengthIsDeclaredAndTheBodyRunsPastTheLimit() {
        var body = new RecordingBody(bytes(16 * 1024), 512);

        var result = BoundedDownload.collect(body, null, 1024, () -> TOO_LARGE);

        assertSame(TOO_LARGE, failureOf(result));
        assertTrue(body.cancelled);
    }

    @Test
    void propagatesAFailureRaisedByTheBody() {
        var failure = new IllegalStateException("connection reset");

        var result = BoundedDownload.collect(bodyFailingWith(failure), null, 1024, () -> TOO_LARGE);

        assertSame(failure, failureOf(result));
    }

    @Test
    void rejectsANegativeLimit() {
        var body = new RecordingBody(new byte[0], 16);

        assertThrows(IllegalArgumentException.class,
                () -> BoundedDownload.collect(body, 0L, -1, () -> TOO_LARGE));
    }

    @Test
    void requiresABodyAndAFailureSupplier() {
        assertThrows(NullPointerException.class,
                () -> BoundedDownload.collect(null, 0L, 16, () -> TOO_LARGE));
        assertThrows(NullPointerException.class,
                () -> BoundedDownload.collect(new RecordingBody(new byte[0], 16), 0L, 16, null));
    }

    private static Throwable failureOf(java.util.concurrent.CompletableFuture<byte[]> result) {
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
            data[i] = (byte) (i % 251);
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
