/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

/**
 * Resolved storage coordinates passed by the filter core to an {@link ObjectStore}.
 *
 * @param storageId  storage mapping identifier stored in claim-check envelopes
 * @param bucketName target bucket name
 * @param region     AWS region of the bucket
 * @param roleArn    IAM role ARN assumed for operations against this target
 * @param accountId  12-digit AWS account ID extracted from {@code roleArn} (expected bucket owner)
 * @param externalId optional STS external ID (nullable)
 * @param topic      Kafka topic name triggering the operation (used for STS role session naming)
 */
public record StorageTarget(
        String storageId,
        String bucketName,
        String region,
        String roleArn,
        String accountId,
        String externalId,
        String topic
) {

    public StorageTarget {
        requireNonBlank(storageId, "storageId");
        requireNonBlank(bucketName, "bucketName");
        requireNonBlank(region, "region");
        requireNonBlank(roleArn, "roleArn");
        requireNonBlank(accountId, "accountId");
        requireNonBlank(topic, "topic");
        if (externalId != null && externalId.isBlank()) {
            throw new IllegalArgumentException("externalId must not be blank when present");
        }
    }

    @Override
    public String toString() {
        // Never expose externalId, roleArn, accountId, or bucketName in logs or exceptions.
        return "StorageTarget[storageId=" + storageId + ", topic=" + topic + "]";
    }

    private static void requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }
}
