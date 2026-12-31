/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

/**
 * What is left of the {@link FetchLimits} while one fetch response is planned.
 *
 * <p>Whole record batches are taken, because a consumer resumes after the last batch it receives.
 * The first batch is taken whatever its size, so a batch larger than the limits cannot stop a
 * consumer for good.
 */
final class FetchAllowance {

    private final FetchLimits limits;
    private long takenBytes;
    private long takenRecords;

    FetchAllowance(FetchLimits limits) {
        this.limits = limits;
    }

    FetchAllowance(FetchAllowance other) {
        this.limits = other.limits;
        this.takenBytes = other.takenBytes;
        this.takenRecords = other.takenRecords;
    }

    boolean allows(long batchBytes, int batchRecords) {
        boolean firstBatch = takenRecords == 0;
        boolean fits = takenBytes + batchBytes <= limits.maxRestoredBytes()
                && takenRecords + batchRecords <= limits.maxRestoredRecords();
        return firstBatch || fits;
    }

    boolean tryTake(long batchBytes, int batchRecords) {
        if (!allows(batchBytes, batchRecords)) {
            return false;
        }
        takenBytes += batchBytes;
        takenRecords += batchRecords;
        return true;
    }
}
