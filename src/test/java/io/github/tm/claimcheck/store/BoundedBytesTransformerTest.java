/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletionException;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The SDK stops its call timers when the future a transformer returned from {@code prepare()}
 * completes. These tests pin the property that makes the configured call timeout cover the
 * download: the future stays pending until the body has actually been collected.
 */
class BoundedBytesTransformerTest {

    private static final long MAX_BYTES = 64 * 1024;
    private static final long SMALL_LIMIT = 1024;
    private static final long SOME_TIMEOUT_MILLIS = 1_000L;

    private static final ObjectStoreException TOO_LARGE =
            new ObjectStoreException(Reason.OTHER, "stored object exceeds maxBytes");

    @Test
    void theResultIsStillPendingWhenTheBodyHasOnlyBeenHandedOver() {
        var transformer = new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE);
        var body = new ManualBody();

        var result = transformer.prepare();
        transformer.onResponse(responseDeclaring(SMALL_LIMIT));
        transformer.onStream(body);

        assertFalse(result.isDone(),
                "completing here would stop the SDK's call timers at the response headers");
    }

    @Test
    void theResultCompletesOnlyOnceTheBodyCompletes() {
        var transformer = new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE);
        var body = new ManualBody();

        var result = transformer.prepare();
        transformer.onResponse(responseDeclaring(6L));
        transformer.onStream(body);
        body.emit("claim");

        assertFalse(result.isDone(), "a partly delivered body is not a finished download");

        body.emit("!");
        body.complete();

        assertArrayEquals("claim!".getBytes(StandardCharsets.UTF_8), result.join());
    }

    @Test
    void aCallFailureTheSdkReportsFailsTheResult() {
        var transformer = new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE);
        var timeout = ApiCallTimeoutException.create(SOME_TIMEOUT_MILLIS);

        var result = transformer.prepare();
        transformer.onResponse(responseDeclaring(SMALL_LIMIT));
        transformer.onStream(new ManualBody());
        transformer.exceptionOccurred(timeout);

        var failure = assertThrows(CompletionException.class, result::join);
        assertSame(timeout, failure.getCause());
    }

    @Test
    void aCallTheSdkAbandonsStopsTheBodyFromBuffering() {
        var transformer = new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE);
        var body = new ManualBody();

        var result = transformer.prepare();
        transformer.onResponse(responseDeclaring(MAX_BYTES));
        transformer.onStream(body);
        body.emit("first");
        transformer.exceptionOccurred(ApiCallTimeoutException.create(SOME_TIMEOUT_MILLIS));
        body.emit("second");

        assertTrue(body.cancelled, "a body nobody is waiting for is cancelled, not drained");
        assertTrue(result.isCompletedExceptionally());
    }

    @Test
    void eachAttemptStartsFromAnEmptyBuffer() {
        var transformer = new BoundedBytesTransformer(MAX_BYTES, () -> TOO_LARGE);

        var abandoned = transformer.prepare();
        transformer.onResponse(responseDeclaring(MAX_BYTES));
        var firstBody = new ManualBody();
        transformer.onStream(firstBody);
        firstBody.emit("from-the-first-attempt");
        transformer.exceptionOccurred(ApiCallTimeoutException.create(SOME_TIMEOUT_MILLIS));

        var retried = transformer.prepare();
        transformer.onResponse(responseDeclaring(5L));
        var secondBody = new ManualBody();
        transformer.onStream(secondBody);
        secondBody.emit("fresh");
        secondBody.complete();

        assertTrue(abandoned.isCompletedExceptionally());
        assertArrayEquals("fresh".getBytes(StandardCharsets.UTF_8), retried.join());
    }

    @Test
    void anObjectThatDeclaresMoreThanTheLimitIsRejectedWithoutReadingIt() {
        var transformer = new BoundedBytesTransformer(SMALL_LIMIT, () -> TOO_LARGE);
        var body = new ManualBody();

        var result = transformer.prepare();
        transformer.onResponse(responseDeclaring(4 * SMALL_LIMIT));
        transformer.onStream(body);

        var failure = assertThrows(CompletionException.class, result::join);
        assertSame(TOO_LARGE, failure.getCause());
        assertTrue(body.cancelled);
    }

    @Test
    void aResponseWithoutADeclaredLengthIsStillBounded() {
        var tinyLimit = 4;
        var transformer = new BoundedBytesTransformer(tinyLimit, () -> TOO_LARGE);
        var body = new ManualBody();

        var result = transformer.prepare();
        transformer.onResponse(responseDeclaring(null));
        transformer.onStream(body);
        body.emit("x".repeat(tinyLimit + 1));

        var failure = assertThrows(CompletionException.class, result::join);
        assertSame(TOO_LARGE, failure.getCause());
    }

    @Test
    void aNegativeLimitIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new BoundedBytesTransformer(-1, () -> TOO_LARGE));
    }

    private static GetObjectResponse responseDeclaring(Long contentLength) {
        return GetObjectResponse.builder().contentLength(contentLength).build();
    }

    /**
     * A body the test delivers by hand, so that a download can be left part-delivered for as long
     * as an assertion needs.
     */
    private static final class ManualBody implements SdkPublisher<ByteBuffer> {

        private Subscriber<? super ByteBuffer> subscriber;
        private boolean cancelled;

        @Override
        public void subscribe(Subscriber<? super ByteBuffer> subscriber) {
            this.subscriber = subscriber;
            subscriber.onSubscribe(new Subscription() {

                @Override
                public void request(long n) {
                }

                @Override
                public void cancel() {
                    cancelled = true;
                }
            });
        }

        private void emit(String chunk) {
            subscriber.onNext(ByteBuffer.wrap(chunk.getBytes(StandardCharsets.UTF_8)));
        }

        private void complete() {
            subscriber.onComplete();
        }
    }
}
