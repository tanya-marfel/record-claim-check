/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.http.HttpStatusCode;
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

    private static final List<Class<? extends Throwable>> TIMEOUT_TYPES = List.of(
            ApiCallTimeoutException.class,
            ApiCallAttemptTimeoutException.class,
            TimeoutException.class);

    private static final List<Class<? extends Throwable>> NETWORK_FAILURE_TYPES = List.of(IOException.class);

    /** Exception types named in a redacted summary before it is truncated. */
    private static final int MAX_SUMMARIZED_CAUSES = 5;

    /** Longest service-supplied field kept in a redacted summary. */
    private static final int MAX_FIELD_LENGTH = 64;

    private static final String TYPE_SEPARATOR = " <- ";

    private S3Failures() {
    }

    /**
     * Converts {@code throwable} into an {@link ObjectStoreException} describing {@code operation}
     * against {@code target}.
     */
    static ObjectStoreException toObjectStoreException(
            S3Operation operation,
            StorageTarget target,
            Throwable throwable
    ) {
        var cause = unwrap(throwable);
        var alreadyMapped = findInChain(cause, ObjectStoreException.class);
        if (alreadyMapped.isPresent()) {
            return alreadyMapped.get();
        }
        var reason = classify(cause);
        return new ObjectStoreException(
                reason, message(operation, target, reason, statusDetail(cause)), redacted(cause));
    }

    /**
     * Reports an object larger than the record's envelope claims. It is not {@code NOT_FOUND}:
     * the fetch path turns that reason into {@code CORRUPT_MESSAGE} for the consumer, and an
     * oversized object is an operational problem with storage, not a record the broker should
     * disown (ADR 0004).
     */
    static ObjectStoreException storedObjectTooLarge(StorageTarget target, long maxBytes) {
        var detail = " stored object exceeds" + field("maxBytes", maxBytes);
        return new ObjectStoreException(
                Reason.OTHER, message(S3Operation.GET, target, Reason.OTHER, detail));
    }

    /**
     * Reports a failed {@code sts:AssumeRole} for {@code roleSessionName} with the SDK failure
     * replaced by a redacted summary, keeping the reason the failure classifies as.
     *
     * <p>Unlike a failure on the request path, this one is redacted where it is thrown. The SDK
     * refreshes assumed-role credentials on a background task and logs whatever escapes that task
     * directly, so a failure left intact would reach a log before this store could map it.
     */
    static ObjectStoreException assumeRoleFailed(String roleSessionName, Throwable throwable) {
        var cause = unwrap(throwable);
        var reason = classify(cause);
        var message = "STS assume-role failed reason=%s%s%s"
                .formatted(reason, statusDetail(cause), field("session", roleSessionName));
        return new ObjectStoreException(reason, message, redacted(cause));
    }

    /**
     * Classifies {@code cause}, which must already be unwrapped.
     *
     * <p>A failure this store already classified keeps its reason even when it arrives nested,
     * because the SDK wraps whatever credential resolution threw.
     */
    static Reason classify(Throwable cause) {
        var nestedStoreFailure = findInChain(cause, ObjectStoreException.class);
        if (nestedStoreFailure.isPresent()) {
            return nestedStoreFailure.get().reason();
        }
        if (cause instanceof NoSuchKeyException) {
            return Reason.NOT_FOUND;
        }
        if (chainContainsAny(cause, TIMEOUT_TYPES)) {
            return Reason.TIMEOUT;
        }
        if (wasShedByFullQueue(cause)) {
            return Reason.THROTTLED_OR_UNAVAILABLE;
        }
        if (cause instanceof SdkServiceException serviceException) {
            return classifyServiceException(serviceException);
        }
        if (cause instanceof SdkClientException && chainContainsAny(cause, NETWORK_FAILURE_TYPES)) {
            return Reason.THROTTLED_OR_UNAVAILABLE;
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
            case HttpStatusCode.UNAUTHORIZED, HttpStatusCode.FORBIDDEN -> Reason.ACCESS_DENIED;
            case HttpStatusCode.NOT_FOUND -> Reason.OTHER;
            case HttpStatusCode.REQUEST_TIMEOUT -> Reason.TIMEOUT;
            case HttpStatusCode.THROTTLING -> Reason.THROTTLED_OR_UNAVAILABLE;
            default -> statusCode >= HttpStatusCode.INTERNAL_SERVER_ERROR
                    ? Reason.THROTTLED_OR_UNAVAILABLE
                    : Reason.OTHER;
        };
    }

    /**
     * Whether work was refused because a bounded queue was full, which is load rather than a
     * permanent failure.
     */
    private static boolean wasShedByFullQueue(Throwable cause) {
        return findInChain(cause, RejectedExecutionException.class).isPresent();
    }

    private static String errorCodeOf(SdkServiceException exception) {
        if (exception instanceof AwsServiceException awsException) {
            var details = awsException.awsErrorDetails();
            return details == null ? null : details.errorCode();
        }
        return null;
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
     * Lists {@code cause} and its causes, outermost first, stopping at a cause that repeats.
     */
    private static List<Throwable> causeChain(Throwable cause) {
        var chain = new ArrayList<Throwable>();
        var seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        for (var current = cause; current != null && seen.add(current); current = current.getCause()) {
            chain.add(current);
        }
        return chain;
    }

    /**
     * Returns the first {@code type} in {@code cause}'s chain, if there is one.
     */
    private static <T extends Throwable> Optional<T> findInChain(Throwable cause, Class<T> type) {
        return causeChain(cause).stream().filter(type::isInstance).map(type::cast).findFirst();
    }

    private static boolean chainContainsAny(Throwable cause, List<Class<? extends Throwable>> types) {
        return causeChain(cause).stream()
                .anyMatch(link -> types.stream().anyMatch(type -> type.isInstance(link)));
    }

    /**
     * Formats a failure with {@code target}'s own {@code toString}, which exposes only the storage
     * id and topic. {@code detail} is empty or starts with a space.
     */
    private static String message(S3Operation operation, StorageTarget target, Reason reason, String detail) {
        return "S3 %s failed reason=%s%s %s".formatted(operation, reason, detail, target);
    }

    private static String field(String name, Object value) {
        return " " + name + "=" + value;
    }

    private static String statusDetail(Throwable cause) {
        return cause instanceof SdkServiceException serviceException
                ? field("status", serviceException.statusCode())
                : "";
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
        var summary = new StringBuilder(typeChainOf(cause)).append(statusDetail(cause));
        if (cause instanceof SdkServiceException serviceException) {
            summary.append(plainTokenField("errorCode", errorCodeOf(serviceException)));
            summary.append(plainTokenField("requestId", serviceException.requestId()));
        }
        return summary.toString();
    }

    /**
     * Names the exception types in {@code cause}'s chain, outermost first. A type name identifies
     * the kind of failure, a refused connection against an expired certificate for example, and
     * contains nothing the SDK was given.
     */
    private static String typeChainOf(Throwable cause) {
        return causeChain(cause).stream()
                .limit(MAX_SUMMARIZED_CAUSES)
                .map(link -> link.getClass().getSimpleName())
                .collect(Collectors.joining(TYPE_SEPARATOR));
    }

    /**
     * Renders a service-supplied field only when it is a short, plain token. The value arrives in a
     * response header or body, so it is untrusted however ordinary it usually looks; anything else
     * is dropped rather than rendered.
     */
    private static String plainTokenField(String name, String value) {
        return isPlainToken(value) ? field(name, value) : "";
    }

    private static boolean isPlainToken(String value) {
        return value != null
                && !value.isBlank()
                && value.length() <= MAX_FIELD_LENGTH
                && value.chars().allMatch(c -> isPlainTokenCharacter((char) c));
    }

    private static boolean isPlainTokenCharacter(char c) {
        return Ascii.isLetterOrDigit(c) || c == '.' || c == '_' || c == '-';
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
