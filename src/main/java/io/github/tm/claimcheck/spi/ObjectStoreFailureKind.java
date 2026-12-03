/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

/**
 * Fixed set of object store failure classifications (ADR 0010).
 *
 * <p>Store implementations report failures using only these kinds; the filter core maps them
 * to the Kafka protocol error codes defined in ADR 0004.
 */
public enum ObjectStoreFailureKind {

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
