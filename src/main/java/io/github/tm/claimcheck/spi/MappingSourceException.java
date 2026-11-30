/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

/**
 * Signals a source-level failure while reading or parsing mappings
 * (for example, a missing file or broken YAML syntax).
 */
public class MappingSourceException extends RuntimeException {

    public MappingSourceException(String message) {
        super(message);
    }

    public MappingSourceException(String message, Throwable cause) {
        super(message, cause);
    }
}
