/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

/**
 * Record of a mapping rejected during snapshot construction (validation error,
 * ownership violation, or duplicate storage ID).
 */
public record RejectedMapping(String namespace, String name, String reason) {
}
