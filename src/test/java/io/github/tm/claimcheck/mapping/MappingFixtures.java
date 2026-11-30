/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.List;

import io.github.tm.claimcheck.spi.RawStorageMapping;

final class MappingFixtures {

    static final String ORDERS_NAMESPACE = "team-orders";
    static final String PAYMENTS_NAMESPACE = "team-payments";
    static final String ORDERS_STORAGE_ID = "orders-large-payloads";
    static final String ORDERS_BUCKET = "example-claim-checks-orders";
    static final String ORDERS_REGION = "eu-west-1";
    static final String ORDERS_ROLE_ARN = "arn:aws:iam::111122223333:role/claim-check/orders";
    static final String ORDERS_EXTERNAL_ID = "example-external-id-change-me";
    static final String ORDERS_KEY_PREFIX = "claim-checks/";

    private MappingFixtures() {
    }

    static RawStorageMapping rawOrdersMapping() {
        return new RawStorageMapping(
                ORDERS_NAMESPACE,
                ORDERS_STORAGE_ID,
                List.of("orders.large"),
                ORDERS_BUCKET,
                ORDERS_REGION,
                ORDERS_ROLE_ARN,
                ORDERS_EXTERNAL_ID,
                ORDERS_KEY_PREFIX,
                1_048_576L,
                "active"
        );
    }

    static RawStorageMapping rawMapping(
            String namespace,
            String name,
            List<String> topics,
            String state
    ) {
        return new RawStorageMapping(
                namespace,
                name,
                topics,
                "example-claim-checks-" + name,
                ORDERS_REGION,
                "arn:aws:iam::111122223333:role/claim-check/" + name,
                ORDERS_EXTERNAL_ID,
                ORDERS_KEY_PREFIX,
                1_048_576L,
                state
        );
    }

    static StorageMapping validOrdersMapping() {
        return StorageMapping.fromRaw(rawOrdersMapping());
    }

    static TopicOwnership ordersOwnership() {
        return new TopicOwnership(ORDERS_NAMESPACE, List.of("orders.*"));
    }

    static TopicOwnership paymentsOwnership() {
        return new TopicOwnership(PAYMENTS_NAMESPACE, List.of("payments.*"));
    }
}
