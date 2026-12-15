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
 * <p>Messages carry the operation, storage id, topic, and HTTP status only. The SDK failure is
 * not attached as the cause: it is replaced by a {@link RedactedCause} summarizing its type chain,
 * status, error code, and request id. Object keys, bucket names, payloads, endpoints, and
 * credentials therefore appear nowhere in a reported failure, message or cause.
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

    /** Exception types named in a redacted summary before it is truncated. */
    private static final int MAX_SUMMARIZED_CAUSES = 5;

    /** Longest service-supplied field kept in a redacted summary. */
    private static final int MAX_FIELD_LENGTH = 64;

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
        return new ObjectStoreException(
                reason, describe(operation, target, reason, cause), redacted(cause));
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

    /**
     * Replaces the SDK failure with a cause carrying its shape but none of its text.
     *
     * <p>An {@link ObjectStoreException} must not carry record payloads, credentials, signed URLs,
     * full object keys, or configuration values in its message or in any of its causes. SDK
     * messages do carry such values: a client failure quotes the endpoint it could not reach, and
     * a signing or argument failure quotes the request it was given, object key included. Rendering
     * one in a stack trace would publish them. The chain of exception types, the HTTP status, the
     * service error code, and the request id say what went wrong without quoting anything, so those
     * are kept and every message is dropped. The original stack trace is kept because its frames
     * name code rather than data.
     */
    private static Throwable redacted(Throwable cause) {
        var redacted = new RedactedCause(summarize(cause));
        redacted.setStackTrace(cause.getStackTrace());
        return redacted;
    }

    /**
     * Summarizes {@code cause} as its chain of exception types followed, for a service failure, by
     * the fields S3 defines: status, error code, and request id.
     */
    private static String summarize(Throwable cause) {
        var summary = new StringBuilder(typeChainOf(cause));
        if (cause instanceof SdkServiceException serviceException) {
            summary.append(" status=").append(serviceException.statusCode());
            appendIfPlainToken(summary, "errorCode", errorCodeOf(serviceException));
            appendIfPlainToken(summary, "requestId", serviceException.requestId());
        }
        return summary.toString();
    }

    /**
     * Names the exception types in {@code cause}'s chain, outermost first. A type name identifies
     * the kind of failure, a refused connection against an expired certificate for example, and
     * contains nothing the SDK was given.
     */
    private static String typeChainOf(Throwable cause) {
        var types = new StringBuilder();
        var current = cause;
        for (int depth = 0; current != null && depth < MAX_SUMMARIZED_CAUSES; depth++) {
            types.append(depth == 0 ? "" : " <- ").append(current.getClass().getSimpleName());
            current = current.getCause() == current ? null : current.getCause();
        }
        return types.toString();
    }

    /**
     * Appends a service-supplied field only when it is a short, plain token. The value arrives in a
     * response header or body, so it is untrusted however ordinary it usually looks; anything else
     * is dropped rather than rendered.
     */
    private static void appendIfPlainToken(StringBuilder summary, String field, String value) {
        if (value == null || value.isBlank() || value.length() > MAX_FIELD_LENGTH) {
            return;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean plain = Character.isLetterOrDigit(c) && c < 128 || c == '.' || c == '_' || c == '-';
            if (!plain) {
                return;
            }
        }
        summary.append(' ').append(field).append('=').append(value);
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

    /**
     * Stands in for an SDK failure inside an {@link ObjectStoreException}'s chain. It carries a
     * summary of that failure and its stack trace, and never its message or its own causes, so the
     * whole chain can be rendered wherever the filter reports a storage error.
     */
    static final class RedactedCause extends RuntimeException {

        private RedactedCause(String summary) {
            super(summary);
        }
    }
}
