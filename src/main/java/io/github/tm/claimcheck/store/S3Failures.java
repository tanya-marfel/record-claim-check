/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.IOException;
import java.net.ConnectException;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;

import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Maps AWS SDK and STS failures onto the fixed {@link Reason} set the filter core understands
 * (ADR 0004, ADR 0010).
 *
 * <p>Only a genuinely missing object yields {@link Reason#NOT_FOUND}, because the fetch path turns
 * that reason into {@code CORRUPT_MESSAGE}, which the Java consumer raises to the application.
 * Every other failure, including an ambiguous one, stays retriable. A bucket that does not exist
 * and a {@code 403} returned in place of a {@code 404} (which S3 does when the assumed role lacks
 * {@code s3:ListBucket} on the prefix, see ADR 0009) are therefore never reported as missing.
 *
 * <p>Messages carry the operation, storage id, topic, and HTTP status only. Object keys, bucket
 * names, payloads, endpoints, and credentials never appear in them.
 */
final class S3Failures {

    private static final Set<String> ACCESS_DENIED_CODES = Set.of(
            "accessdenied",
            "accessdeniedexception",
            "allaccessdisabled",
            "expiredtoken",
            "invalidaccesskeyid",
            "invalidclienttokenid",
            "invalididentitytoken",
            "signaturedoesnotmatch",
            "unauthorizedoperation");

    private static final Set<String> NOT_FOUND_CODES = Set.of("nosuchkey");

    private S3Failures() {
    }

    /**
     * Converts {@code throwable} into an {@link ObjectStoreException} describing {@code operation}
     * against {@code target}.
     */
    static ObjectStoreException toObjectStoreException(
            String operation,
            StorageTarget target,
            Throwable throwable
    ) {
        var cause = unwrap(throwable);
        var alreadyMapped = findInChain(cause, ObjectStoreException.class);
        if (alreadyMapped != null) {
            return alreadyMapped;
        }
        var reason = classify(cause);
        return new ObjectStoreException(reason, describe(operation, target, reason, cause), cause);
    }

    /**
     * Classifies {@code cause}, which must already be unwrapped.
     *
     * <p>A failure this store already classified keeps its reason even when it arrives nested,
     * because the SDK wraps whatever credential resolution threw.
     */
    static Reason classify(Throwable cause) {
        var nestedStoreFailure = findInChain(cause, ObjectStoreException.class);
        if (nestedStoreFailure != null) {
            return nestedStoreFailure.reason();
        }
        if (cause instanceof NoSuchKeyException) {
            return Reason.NOT_FOUND;
        }
        if (isTimeout(cause)) {
            return Reason.TIMEOUT;
        }
        if (wasShedByFullQueue(cause)) {
            return Reason.THROTTLED_OR_UNAVAILABLE;
        }
        if (cause instanceof SdkServiceException serviceException) {
            return classifyServiceException(serviceException);
        }
        if (cause instanceof SdkClientException clientException) {
            return classifyClientException(clientException);
        }
        return Reason.OTHER;
    }

    private static Reason classifyServiceException(SdkServiceException exception) {
        if (exception.isThrottlingException()) {
            return Reason.THROTTLED_OR_UNAVAILABLE;
        }
        var errorCode = normalize(errorCodeOf(exception));
        if (ACCESS_DENIED_CODES.contains(errorCode)) {
            return Reason.ACCESS_DENIED;
        }
        if (NOT_FOUND_CODES.contains(errorCode)) {
            return Reason.NOT_FOUND;
        }
        return classifyStatusCode(exception.statusCode());
    }

    /**
     * Classifies a service failure by status alone. A {@code 404} that reaches here is not
     * {@code NoSuchKey}, a missing bucket for example, so it is operational rather than a missing
     * object and must not reach the consumer as {@code CORRUPT_MESSAGE}.
     */
    private static Reason classifyStatusCode(int statusCode) {
        return switch (statusCode) {
            case 401, 403 -> Reason.ACCESS_DENIED;
            case 404 -> Reason.OTHER;
            case 408 -> Reason.TIMEOUT;
            case 429 -> Reason.THROTTLED_OR_UNAVAILABLE;
            default -> statusCode >= 500 ? Reason.THROTTLED_OR_UNAVAILABLE : Reason.OTHER;
        };
    }

    private static Reason classifyClientException(SdkClientException exception) {
        var current = (Throwable) exception;
        while (current != null) {
            if (current instanceof ConnectException || current instanceof IOException) {
                return Reason.THROTTLED_OR_UNAVAILABLE;
            }
            current = current.getCause() == current ? null : current.getCause();
        }
        return Reason.OTHER;
    }

    /**
     * Whether work was refused because a bounded queue was full, which is load rather than a
     * permanent failure.
     */
    private static boolean wasShedByFullQueue(Throwable cause) {
        return findInChain(cause, RejectedExecutionException.class) != null;
    }

    private static boolean isTimeout(Throwable cause) {
        var current = cause;
        while (current != null) {
            if (current instanceof ApiCallTimeoutException
                    || current instanceof ApiCallAttemptTimeoutException
                    || current instanceof TimeoutException) {
                return true;
            }
            current = current.getCause() == current ? null : current.getCause();
        }
        return false;
    }

    /**
     * Returns the first {@code type} in {@code cause}'s chain, or {@code null} when there is none.
     */
    private static <T extends Throwable> T findInChain(Throwable cause, Class<T> type) {
        var current = cause;
        while (current != null) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            current = current.getCause() == current ? null : current.getCause();
        }
        return null;
    }

    private static String errorCodeOf(SdkServiceException exception) {
        if (exception instanceof software.amazon.awssdk.awscore.exception.AwsServiceException awsException) {
            var details = awsException.awsErrorDetails();
            return details == null ? null : details.errorCode();
        }
        return null;
    }

    /**
     * Describes the failure using {@code target}'s own {@code toString}, which exposes only the
     * storage id and topic.
     */
    private static String describe(String operation, StorageTarget target, Reason reason, Throwable cause) {
        var status = cause instanceof SdkServiceException serviceException
                ? " status=" + serviceException.statusCode()
                : "";
        return "S3 %s failed reason=%s%s %s".formatted(operation, reason, status, target);
    }

    private static String normalize(String errorCode) {
        return errorCode == null ? "" : errorCode.toLowerCase(Locale.ROOT);
    }

    private static Throwable unwrap(Throwable throwable) {
        var current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
