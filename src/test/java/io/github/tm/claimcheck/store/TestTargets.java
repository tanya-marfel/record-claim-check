/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Placeholder storage targets shared by the S3 store tests. Every value is an obvious
 * nonfunctional example, never a real bucket, role, account, or external id.
 */
final class TestTargets {

    static final String ORDERS_STORAGE_ID = "orders-large-payloads";
    static final String ORDERS_BUCKET = "example-claim-checks-orders";
    static final String ORDERS_REGION = "eu-west-1";
    static final String ORDERS_ACCOUNT_ID = "111122223333";
    static final String ORDERS_ROLE_PATH = "role/claim-check/orders";
    static final String ORDERS_ROLE_ARN = roleArn(ORDERS_ACCOUNT_ID, ORDERS_ROLE_PATH);
    static final String ORDERS_EXTERNAL_ID = "example-external-id-change-me";
    static final String ORDERS_TOPIC = "orders.large";

    static final StorageTarget ORDERS = new StorageTarget(
            ORDERS_STORAGE_ID,
            ORDERS_BUCKET,
            ORDERS_REGION,
            ORDERS_ROLE_ARN,
            ORDERS_ACCOUNT_ID,
            ORDERS_EXTERNAL_ID,
            ORDERS_TOPIC
    );

    static final String PAYMENTS_BUCKET = "example-claim-checks-payments";
    static final String PAYMENTS_ACCOUNT_ID = "444455556666";

    static final StorageTarget PAYMENTS = new StorageTarget(
            "payments-large-payloads",
            PAYMENTS_BUCKET,
            "us-east-1",
            roleArn(PAYMENTS_ACCOUNT_ID, "role/claim-check/payments"),
            PAYMENTS_ACCOUNT_ID,
            null,
            "payments.large"
    );

    private TestTargets() {
    }

    /**
     * The orders target moved to {@code region}, {@code topic} and {@code rolePath}, for tests
     * that need targets differing in exactly those.
     */
    static StorageTarget orders(String region, String topic, String rolePath) {
        return new StorageTarget(
                ORDERS_STORAGE_ID,
                ORDERS_BUCKET,
                region,
                roleArn(ORDERS_ACCOUNT_ID, rolePath),
                ORDERS_ACCOUNT_ID,
                ORDERS_EXTERNAL_ID,
                topic
        );
    }

    private static String roleArn(String accountId, String rolePath) {
        return "arn:aws:iam::" + accountId + ":" + rolePath;
    }
}
