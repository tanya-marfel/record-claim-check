/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.List;

/**
 * Unvalidated storage mapping entry as supplied by a {@link MappingSource}.
 *
 * <p>Sources return raw entries verbatim; the filter core validates each entry individually,
 * applies topic ownership rules, and rejects invalid mappings without blocking valid ones.
 */
public record RawStorageMapping(
        String namespace,
        String name,
        List<String> topics,
        String bucketName,
        String region,
        String roleArn,
        String externalId,
        String keyPrefix,
        Long thresholdBytes,
        String state
) {

    @Override
    public String toString() {
        // Keep sensitive fields (such as externalId) out of logs and exception messages.
        return "RawStorageMapping[namespace=" + namespace + ", name=" + name + "]";
    }
}
