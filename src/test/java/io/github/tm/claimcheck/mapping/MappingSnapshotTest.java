/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import io.github.tm.claimcheck.spi.RawStorageMapping;

import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_BUCKET;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_NAMESPACE;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_REGION;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_STORAGE_ID;
import static io.github.tm.claimcheck.mapping.MappingFixtures.PAYMENTS_NAMESPACE;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ordersOwnership;
import static io.github.tm.claimcheck.mapping.MappingFixtures.paymentsOwnership;
import static io.github.tm.claimcheck.mapping.MappingFixtures.rawMapping;
import static io.github.tm.claimcheck.mapping.MappingFixtures.rawOrdersMapping;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MappingSnapshotTest {

    @Test
    void resolvesActiveMappingForProduceAndFetch() {
        var snapshot = MappingSnapshot.build(List.of(rawOrdersMapping()), List.of(ordersOwnership()));

        assertTrue(snapshot.rejectedMappings().isEmpty());
        var produce = assertInstanceOf(ProduceResolution.Found.class, snapshot.resolveForProduce("orders.large"));
        assertEquals(ORDERS_STORAGE_ID, produce.mapping().name());

        var fetch = assertInstanceOf(FetchResolution.Found.class,
                snapshot.resolveForFetch("orders.large", ORDERS_STORAGE_ID));
        assertEquals(ORDERS_STORAGE_ID, fetch.mapping().name());
    }

    @Test
    void returnsUnmappedWhenTopicHasNoMapping() {
        var snapshot = MappingSnapshot.build(List.of(rawOrdersMapping()), List.of(ordersOwnership()));

        assertInstanceOf(ProduceResolution.Unmapped.class, snapshot.resolveForProduce("orders.small"));
        assertInstanceOf(ProduceResolution.Unmapped.class, snapshot.resolveForProduce("unmapped.topic"));
    }

    @Test
    void resolvesGlobMappingsOnProduceAndFetch() {
        var raw = rawMapping(ORDERS_NAMESPACE, "orders-glob", List.of("orders.v?.large", "orders.bulk.*"), "active");
        var snapshot = MappingSnapshot.build(List.of(raw), List.of(ordersOwnership()));

        var produce = assertInstanceOf(ProduceResolution.Found.class, snapshot.resolveForProduce("orders.v2.large"));
        assertEquals("orders-glob", produce.mapping().name());

        var fetch = assertInstanceOf(FetchResolution.Found.class,
                snapshot.resolveForFetch("orders.bulk.eu", "orders-glob"));
        assertEquals("orders-glob", fetch.mapping().name());
    }

    @Test
    void marksTopicAsConflictedWhenTwoActiveMappingsCoverIt() {
        var exact = rawMapping(ORDERS_NAMESPACE, "orders-exact", List.of("orders.large"), "active");
        var glob = rawMapping(ORDERS_NAMESPACE, "orders-glob", List.of("orders.*"), "active");
        var snapshot = MappingSnapshot.build(List.of(exact, glob), List.of(ordersOwnership()));

        assertTrue(snapshot.rejectedMappings().isEmpty());
        var conflict = assertInstanceOf(ProduceResolution.Conflict.class, snapshot.resolveForProduce("orders.large"));
        assertEquals(2, conflict.mappings().size());

        // A topic matched only by the glob mapping is not conflicted.
        var single = assertInstanceOf(ProduceResolution.Found.class, snapshot.resolveForProduce("orders.other"));
        assertEquals("orders-glob", single.mapping().name());
    }

    @Test
    void readOnlyMappingIsIgnoredForProduceAndUsedForFetch() {
        var oldReadOnly = rawMapping(ORDERS_NAMESPACE, "orders-old", List.of("orders.large"), "readOnly");
        var onlyReadOnly = MappingSnapshot.build(List.of(oldReadOnly), List.of(ordersOwnership()));

        assertInstanceOf(ProduceResolution.Unmapped.class, onlyReadOnly.resolveForProduce("orders.large"));
        var fetched = assertInstanceOf(FetchResolution.Found.class,
                onlyReadOnly.resolveForFetch("orders.large", "orders-old"));
        assertEquals(MappingState.READ_ONLY, fetched.mapping().state());
    }

    @Test
    void activeAndReadOnlyMappingsCoexistDuringBucketMigration() {
        var oldReadOnly = rawMapping(ORDERS_NAMESPACE, "orders-v1", List.of("orders.large"), "readOnly");
        var newActive = rawMapping(ORDERS_NAMESPACE, "orders-v2", List.of("orders.large"), "active");
        var snapshot = MappingSnapshot.build(List.of(oldReadOnly, newActive), List.of(ordersOwnership()));

        var produce = assertInstanceOf(ProduceResolution.Found.class, snapshot.resolveForProduce("orders.large"));
        assertEquals("orders-v2", produce.mapping().name());

        var fetchOld = assertInstanceOf(FetchResolution.Found.class,
                snapshot.resolveForFetch("orders.large", "orders-v1"));
        assertEquals("orders-v1", fetchOld.mapping().name());

        var fetchNew = assertInstanceOf(FetchResolution.Found.class,
                snapshot.resolveForFetch("orders.large", "orders-v2"));
        assertEquals("orders-v2", fetchNew.mapping().name());
    }

    @Test
    void fetchDistinguishesUnknownStorageIdFromWrongTopic() {
        var snapshot = MappingSnapshot.build(
                List.of(
                        rawMapping(ORDERS_NAMESPACE, "orders-store", List.of("orders.large"), "active"),
                        rawMapping(PAYMENTS_NAMESPACE, "payments-store", List.of("payments.large"), "active")
                ),
                List.of(ordersOwnership(), paymentsOwnership())
        );

        var unknown = assertInstanceOf(FetchResolution.UnknownStorageId.class,
                snapshot.resolveForFetch("orders.large", "does-not-exist"));
        assertEquals("does-not-exist", unknown.storageId());

        var wrongTopic = assertInstanceOf(FetchResolution.TopicNotCovered.class,
                snapshot.resolveForFetch("orders.large", "payments-store"));
        assertEquals("payments-store", wrongTopic.storageId());
        assertEquals("orders.large", wrongTopic.topic());
    }

    @Test
    void rejectsUnauthorizedMappingsWhileKeepingAuthorizedOnes() {
        var validOrders = rawMapping(ORDERS_NAMESPACE, "orders-ok", List.of("orders.large"), "active");
        var hijackPayments = rawMapping(ORDERS_NAMESPACE, "orders-hijack", List.of("payments.large"), "active");
        var wildcardEscalation = rawMapping(ORDERS_NAMESPACE, "orders-star", List.of("*"), "active");
        var partialUnauthorized = rawMapping(ORDERS_NAMESPACE, "orders-mixed",
                List.of("orders.large", "payments.large"), "active");
        var unownedNamespace = rawMapping("team-unknown", "unknown-ns", List.of("orders.large"), "active");

        var snapshot = MappingSnapshot.build(
                List.of(validOrders, hijackPayments, wildcardEscalation, partialUnauthorized, unownedNamespace),
                List.of(ordersOwnership(), paymentsOwnership())
        );

        assertEquals(1, snapshot.mappingsById().size());
        assertTrue(snapshot.mappingsById().containsKey("orders-ok"));
        assertEquals(4, snapshot.rejectedMappings().size());
        assertInstanceOf(ProduceResolution.Unmapped.class, snapshot.resolveForProduce("payments.large"));
    }

    @Test
    void mergesMultipleOwnershipRulesForSameNamespace() {
        var mapping = rawMapping(ORDERS_NAMESPACE, "orders-and-returns",
                List.of("orders.large", "returns.large"), "active");
        var snapshot = MappingSnapshot.build(
                List.of(mapping),
                List.of(
                        new TopicOwnership(ORDERS_NAMESPACE, List.of("orders.*")),
                        new TopicOwnership(ORDERS_NAMESPACE, List.of("returns.*"))
                )
        );

        assertTrue(snapshot.rejectedMappings().isEmpty());
        assertInstanceOf(ProduceResolution.Found.class, snapshot.resolveForProduce("orders.large"));
        assertInstanceOf(ProduceResolution.Found.class, snapshot.resolveForProduce("returns.large"));
    }

    @Test
    void rejectsInvalidMappingsWithoutBlockingValidOnes() {
        var valid = rawOrdersMapping();
        var badArn = new RawStorageMapping(
                ORDERS_NAMESPACE, "bad-arn", List.of("orders.other"),
                ORDERS_BUCKET, ORDERS_REGION, "not-an-arn", null, "", null, "active"
        );
        var badState = rawMapping(ORDERS_NAMESPACE, "bad-state", List.of("orders.other"), "paused");

        var snapshot = MappingSnapshot.build(
                Arrays.asList(valid, null, badArn, badState),
                List.of(ordersOwnership())
        );

        assertEquals(1, snapshot.mappingsById().size());
        assertTrue(snapshot.mappingsById().containsKey(ORDERS_STORAGE_ID));
        assertEquals(3, snapshot.rejectedMappings().size());
    }

    @Test
    void rejectsAllEntriesSharingADuplicateStorageId() {
        var first = rawMapping(ORDERS_NAMESPACE, "shared-id", List.of("orders.large"), "active");
        var second = rawMapping(PAYMENTS_NAMESPACE, "shared-id", List.of("payments.large"), "active");
        var distinct = rawMapping(ORDERS_NAMESPACE, "orders-distinct", List.of("orders.other"), "active");

        var snapshot = MappingSnapshot.build(
                List.of(first, second, distinct),
                List.of(ordersOwnership(), paymentsOwnership())
        );

        assertEquals(1, snapshot.mappingsById().size());
        assertTrue(snapshot.mappingsById().containsKey("orders-distinct"));
        assertEquals(2, snapshot.rejectedMappings().size());
        assertInstanceOf(FetchResolution.UnknownStorageId.class,
                snapshot.resolveForFetch("orders.large", "shared-id"));
        assertInstanceOf(FetchResolution.UnknownStorageId.class,
                snapshot.resolveForFetch("payments.large", "shared-id"));
    }
}
