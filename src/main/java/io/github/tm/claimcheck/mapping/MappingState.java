/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

/**
 * Lifecycle state of a {@link StorageMapping}.
 */
public enum MappingState {

    /**
     * Used for new offloads on produce and restores on fetch.
     */
    ACTIVE,

    /**
     * Used only to restore records written earlier on fetch; never selected on produce.
     */
    READ_ONLY;

    /**
     * Parses a state value from raw mapping input.
     *
     * <p>{@code null} or blank defaults to {@link #ACTIVE}; accepts {@code "active"} and
     * {@code "readOnly"}; rejects anything else with {@link InvalidMappingException}.
     */
    public static MappingState parse(String value) {
        if (value == null || value.isBlank()) {
            return ACTIVE;
        }
        return switch (value) {
            case "active" -> ACTIVE;
            case "readOnly" -> READ_ONLY;
            default -> throw new InvalidMappingException("state must be 'active' or 'readOnly'");
        };
    }
}
