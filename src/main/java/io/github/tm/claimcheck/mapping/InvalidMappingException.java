/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

/**
 * Thrown when an individual storage mapping fails validation.
 *
 * <p>Caught per mapping during snapshot construction so one invalid mapping is rejected and
 * reported without stopping valid mappings from loading.
 */
public class InvalidMappingException extends RuntimeException {

    public InvalidMappingException(String message) {
        super(message);
    }

    public InvalidMappingException(String message, Throwable cause) {
        super(message, cause);
    }
}
