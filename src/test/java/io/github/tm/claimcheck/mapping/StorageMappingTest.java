/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import io.github.tm.claimcheck.spi.RawStorageMapping;

import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_BUCKET;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_EXTERNAL_ID;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_KEY_PREFIX;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_NAMESPACE;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_REGION;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_ROLE_ARN;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_STORAGE_ID;
import static io.github.tm.claimcheck.mapping.MappingFixtures.rawOrdersMapping;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StorageMappingTest {

    @Test
    void acceptsValidMappingWithAllFields() {
        StorageMapping mapping = StorageMapping.fromRaw(rawOrdersMapping());

        assertEquals(ORDERS_NAMESPACE, mapping.namespace());
        assertEquals(ORDERS_STORAGE_ID, mapping.name());
        assertEquals(List.of("orders.large"), mapping.topics());
        assertEquals(ORDERS_BUCKET, mapping.bucketName());
        assertEquals(ORDERS_REGION, mapping.region());
        assertEquals(ORDERS_ROLE_ARN, mapping.roleArn());
        assertEquals(ORDERS_EXTERNAL_ID, mapping.externalId());
        assertEquals(ORDERS_KEY_PREFIX, mapping.keyPrefix());
        assertEquals(1_048_576L, mapping.thresholdBytes());
        assertEquals(MappingState.ACTIVE, mapping.state());
        assertEquals("111122223333", mapping.accountId());
    }

    @Test
    void appliesDefaultsForOptionalFields() {
        var raw = new RawStorageMapping(
                ORDERS_NAMESPACE,
                ORDERS_STORAGE_ID,
                List.of("orders.large"),
                ORDERS_BUCKET,
                ORDERS_REGION,
                ORDERS_ROLE_ARN,
                null,
                null,
                null,
                null
        );

        StorageMapping mapping = StorageMapping.fromRaw(raw);

        assertNull(mapping.externalId());
        assertEquals("", mapping.keyPrefix());
        assertNull(mapping.thresholdBytes());
        assertEquals(MappingState.ACTIVE, mapping.state());
    }

    @Test
    void parsesReadOnlyState() {
        assertEquals(MappingState.ACTIVE, MappingState.parse(null));
        assertEquals(MappingState.ACTIVE, MappingState.parse(""));
        assertEquals(MappingState.ACTIVE, MappingState.parse("   "));
        assertEquals(MappingState.ACTIVE, MappingState.parse("active"));
        assertEquals(MappingState.READ_ONLY, MappingState.parse("readOnly"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "ACTIVE", "readonly", "READ_ONLY", "disabled", "active " })
    void rejectsInvalidState(String state) {
        assertThrows(InvalidMappingException.class, () -> MappingState.parse(state));
    }

    @Test
    void fromRawRejectsNull() {
        assertThrows(InvalidMappingException.class, () -> StorageMapping.fromRaw(null));
    }

    @Test
    void copiesTopicsDefensively() {
        List<String> mutable = new ArrayList<>(List.of("orders.large"));
        var mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, mutable, ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );

        mutable.add("orders.other");

        assertEquals(List.of("orders.large"), mapping.topics());
        assertThrows(UnsupportedOperationException.class, () -> mapping.topics().add("x"));
    }

    @Test
    void extractsAccountIdFromRoleArnWithOrWithoutPath() {
        var withoutPath = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                "arn:aws:iam::999988887777:role/orders-role", null, "", null, MappingState.ACTIVE
        );
        var withNestedPath = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                "arn:aws:iam::012345678901:role/platform/claim-check/orders-role", null, "", null, MappingState.ACTIVE
        );

        assertEquals("999988887777", withoutPath.accountId());
        assertEquals("012345678901", withNestedPath.accountId());
    }

    @Test
    void matchesTopicsUsingGlobPatterns() {
        var mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.v?.large", "orders.bulk.*"),
                ORDERS_BUCKET, ORDERS_REGION, ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );

        assertTrue(mapping.matchesTopic("orders.v1.large"));
        assertTrue(mapping.matchesTopic("orders.bulk.eu"));
        assertFalse(mapping.matchesTopic("orders.v10.large"));
        assertFalse(mapping.matchesTopic("payments.v1.large"));
    }

    @Test
    void toStringDoesNotExposeSensitiveFields() {
        StorageMapping mapping = StorageMapping.fromRaw(rawOrdersMapping());
        RawStorageMapping raw = rawOrdersMapping();

        String mappingText = mapping.toString();
        String rawText = raw.toString();

        assertFalse(mappingText.contains(ORDERS_EXTERNAL_ID));
        assertFalse(mappingText.contains(ORDERS_ROLE_ARN));
        assertFalse(mappingText.contains(ORDERS_BUCKET));
        assertFalse(rawText.contains(ORDERS_EXTERNAL_ID));
        assertFalse(rawText.contains(ORDERS_ROLE_ARN));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   ", " team-orders", "team-orders ", "team\norders", "team\0orders" })
    void rejectsInvalidNamespace(String namespace) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                namespace, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "Orders", "a_b", "a/b", "a b", "ó" })
    void rejectsInvalidStorageId(String storageId) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, storageId, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @Test
    void acceptsAndRejectsStorageIdLengthBounds() {
        var minLen = new StorageMapping(
                ORDERS_NAMESPACE, "a", List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );
        var maxLen = new StorageMapping(
                ORDERS_NAMESPACE, "a".repeat(253), List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );
        assertEquals(1, minLen.name().length());
        assertEquals(253, maxLen.name().length());

        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, "a".repeat(254), List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @Test
    void rejectsNullEmptyOrInvalidTopics() {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, null, ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of(), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, Arrays.asList("orders.large", null), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", " ", "orders/large", "orders large", ".", "..", "orders\\large", "orders\nlarge" })
    void rejectsInvalidTopicPattern(String badTopic) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of(badTopic), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @ValueSource(strings = { "abc", "example-claim-checks-orders", "my.bucket.123", "a0-b1.c2" })
    void acceptsValidBucketNames(String bucket) {
        var mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), bucket, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );
        assertEquals(bucket, mapping.bucketName());
    }

    @Test
    void acceptsMaxLengthBucketNameAndRejectsOverMax() {
        String maxBucket = "a".repeat(63);
        var mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), maxBucket, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );
        assertEquals(63, mapping.bucketName().length());

        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), "a".repeat(64), ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
            "ab",
            "MyBucket",
            "bucket_name",
            "-bucket",
            "bucket-",
            ".bucket",
            "bucket.",
            "my..bucket",
            "192.168.5.4",
            "xn--bucket",
            "sthree-bucket",
            "amzn-s3-demo-bucket",
            "bucket-s3alias",
            "bucket--ol-s3",
            "bucket.mrap",
            "bucket--x-s3",
            "bucket--table-s3"
    })
    void rejectsInvalidBucketNames(String bucket) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), bucket, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @ValueSource(strings = { "eu-west-1", "us-east-1", "ap-southeast-1", "eu-central-1" })
    void acceptsKnownAwsRegions(String region) {
        var mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, region,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        );
        assertEquals(region, mapping.region());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   ", "EU-WEST-1", "mars-west-1", "aws-global", "us-east-99" })
    void rejectsUnknownOrGlobalRegions(String region) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, region,
                ORDERS_ROLE_ARN, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
            "   ",
            "arn:aws:iam::12345:role/orders",
            "arn:aws:iam::1111222233334:role/orders",
            "arn:aws:iam::11112222333a:role/orders",
            "arn:aws:iam::111122223333:user/orders",
            "arn:aws:sts::111122223333:role/orders",
            "arn:aws:iam::111122223333:role/",
            "arn:aws:iam::111122223333:role//orders",
            "arn:aws:iam::111122223333:role/claim-check/",
            "arn:aws:iam::111122223333:role/../orders",
            "arn:aws:iam::111122223333:role/./orders",
            "arn:aws:iam::111122223333:role/claim-check/orders with space"
    })
    void rejectsInvalidRoleArns(String roleArn) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                roleArn, null, "", null, MappingState.ACTIVE
        ));
    }

    @Test
    void rejectsRoleNameLongerThan64Chars() {
        String tooLong = "arn:aws:iam::111122223333:role/" + "r".repeat(65);
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                tooLong, null, "", null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "x", "   ", "has space", "secret\nid", "bad!char" })
    void rejectsInvalidExternalIdWithoutLeakingIt(String externalId) {
        InvalidMappingException ex = assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, externalId, "", null, MappingState.ACTIVE
        ));
        assertEquals("invalid externalId", ex.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = { "/leading", "../escape", "a/../b", "back\\slash", "has space", "ctrl\nchar" })
    void rejectsUnsafeKeyPrefixes(String keyPrefix) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, keyPrefix, null, MappingState.ACTIVE
        ));
    }

    @Test
    void validatesKeyPrefixByUtf8ByteLength() {
        String maxAscii = "a".repeat(512);
        var asciiMapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, maxAscii, null, MappingState.ACTIVE
        );
        assertEquals(maxAscii, asciiMapping.keyPrefix());

        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "a".repeat(513), null, MappingState.ACTIVE
        ));

        // 170 * 3 UTF-8 bytes = 510 bytes (fits within 512 bytes); 171 * 3 = 513 bytes (exceeds 512 bytes).
        String validUtf8 = "\u754c".repeat(170);
        var utf8Mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, validUtf8, null, MappingState.ACTIVE
        );
        assertEquals(validUtf8, utf8Mapping.keyPrefix());

        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "\u754c".repeat(171), null, MappingState.ACTIVE
        ));
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "\u754c".repeat(512), null, MappingState.ACTIVE
        ));
    }

    @ParameterizedTest
    @ValueSource(longs = { 0L, -1L, Long.MIN_VALUE })
    void rejectsNonPositiveThresholdBytes(long threshold) {
        assertThrows(InvalidMappingException.class, () -> new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", threshold, MappingState.ACTIVE
        ));
    }

    @Test
    void acceptsPositiveThresholdBytesAtLowerBound() {
        var mapping = new StorageMapping(
                ORDERS_NAMESPACE, ORDERS_STORAGE_ID, List.of("orders.large"), ORDERS_BUCKET, ORDERS_REGION,
                ORDERS_ROLE_ARN, null, "", 1L, MappingState.ACTIVE
        );
        assertEquals(1L, mapping.thresholdBytes());
    }
}
