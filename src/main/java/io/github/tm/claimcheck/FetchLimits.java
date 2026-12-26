/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

/**
 * How much one fetch response may restore from the object store (ADR 0012).
 *
 * @param maxRestoredBytes   maximum total of the original sizes that the restored envelopes declare
 * @param maxRestoredRecords maximum number of restored record values
 */
public record FetchLimits(long maxRestoredBytes, int maxRestoredRecords) {

    public static final long DEFAULT_MAX_RESTORED_BYTES = 67_108_864L;
    public static final int DEFAULT_MAX_RESTORED_RECORDS = 500;

    public FetchLimits {
        ClaimCheckSupport.requireArgument(maxRestoredBytes > 0, "maxFetchRestoredBytes", "must be positive");
        ClaimCheckSupport.requireArgument(
                maxRestoredBytes <= Integer.MAX_VALUE, "maxFetchRestoredBytes", "must not exceed Integer.MAX_VALUE");
        ClaimCheckSupport.requireArgument(maxRestoredRecords > 0, "maxFetchRestoredRecords", "must be positive");
    }
}
