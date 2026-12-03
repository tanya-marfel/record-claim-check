/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.Objects;

/**
 * Failure reported by an {@link ObjectStore} operation.
 *
 * <p>Messages and causes must never contain record payloads, credentials, signed URLs,
 * full object keys, or plugin configuration values.
 */
public class ObjectStoreException extends RuntimeException {

    /**
     * Fixed set of object store failure classifications (ADR 0010).
     *
     * <p>Store implementations report failures using only these reasons; the filter core maps
     * them to the Kafka protocol error codes defined in ADR 0004.
     */
    public enum Reason {

        /**
         * The requested object does not exist in storage (for example, S3 HTTP 404).
         */
        NOT_FOUND,

        /**
         * Storage or STS denied access to the bucket, prefix, or role.
         */
        ACCESS_DENIED,

        /**
         * Storage or STS throttled the request or is temporarily unavailable.
         */
        THROTTLED_OR_UNAVAILABLE,

        /**
         * The storage or STS call timed out before completing.
         */
        TIMEOUT,

        /**
         * Any other unexpected storage failure.
         */
        OTHER
    }

    private final Reason reason;

    public ObjectStoreException(Reason reason, String message) {
        super(message);
        this.reason = Objects.requireNonNull(reason, "reason");
    }

    public ObjectStoreException(Reason reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = Objects.requireNonNull(reason, "reason");
    }

    public Reason reason() {
        return reason;
    }
}
