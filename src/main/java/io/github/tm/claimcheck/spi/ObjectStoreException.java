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

    private final ObjectStoreFailureKind kind;

    public ObjectStoreException(ObjectStoreFailureKind kind, String message) {
        super(message);
        this.kind = Objects.requireNonNull(kind, "kind");
    }

    public ObjectStoreException(ObjectStoreFailureKind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = Objects.requireNonNull(kind, "kind");
    }

    public ObjectStoreFailureKind kind() {
        return kind;
    }
}
