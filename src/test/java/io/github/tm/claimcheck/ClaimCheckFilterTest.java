/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.compress.Compression;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.header.internals.RecordHeader;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.TimestampType;
import io.kroxylicious.kafka.common.record.internal.CompressionType;
import io.kroxylicious.kafka.common.record.internal.ControlRecordType;
import io.kroxylicious.kafka.common.record.internal.EndTransactionMarker;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;
import io.kroxylicious.kafka.common.record.internal.SimpleRecord;
import io.kroxylicious.kafka.common.utils.ByteBufferOutputStream;
import io.kroxylicious.kafka.transform.BatchAwareMemoryRecordsBuilder;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.metadata.TopicNameMappingException;
import io.kroxylicious.testing.filter.context.MockFilterContext;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.StorageMapping;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.mapping.TopicOwnership;
import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.RawStorageMapping;
import io.github.tm.claimcheck.store.InMemoryObjectStore;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClaimCheckFilterTest {

    private static final long DEFAULT_THRESHOLD = 100L;
    private static final long MAX_VALUE_BYTES = 1024L;
    private static final String ORDERS_TOPIC = "orders.large";
    private static final String PAYMENTS_TOPIC = "payments.large";
    private static final String UNMAPPED_TOPIC = "small.events";
    private static final String ORDERS_BUCKET = "example-claim-checks-orders";
    private static final String ORDERS_STORAGE_ID = "orders-store";
    private static final String PAYMENTS_STORAGE_ID = "payments-store";

    private InMemoryObjectStore.Handle store;
    private StorageResolver resolver;
    private EnvelopeCodec codec;
    private ClaimCheckFilter filter;

    @BeforeEach
    void setUp() {
        store = InMemoryObjectStore.newStandalone();
        codec = new EnvelopeCodec();
        resolver = createResolver(
                List.of(
                        rawMapping("team-orders", ORDERS_STORAGE_ID, List.of("orders.*"), ORDERS_BUCKET, null, "active"),
                        rawMapping("team-payments", PAYMENTS_STORAGE_ID, List.of("payments.*"),
                                "example-claim-checks-payments", 50L, "active")
                ),
                List.of(
                        new TopicOwnership("team-orders", List.of("orders.*")),
                        new TopicOwnership("team-payments", List.of("payments.*"))
                )
        );
        filter = new ClaimCheckFilter(resolver, store, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, null);
    }

    @AfterEach
    void tearDown() {
        if (resolver != null) {
            resolver.close();
        }
        if (store != null) {
            store.close();
        }
    }

    @Test
    void offloadsValuesOverThresholdAndRestoresOnFetch() {
        byte[] largeValue = bytesOf('A', 250);
        byte[] atThreshold = bytesOf('B', 100);
        byte[] underThreshold = bytesOf('C', 20);
        byte[] emptyValue = new byte[0];
        Header[] headers = { new RecordHeader("trace-id", "abc-123".getBytes(StandardCharsets.UTF_8)) };

        MemoryRecords input = buildRecords(
                CompressionType.GZIP,
                42L, (short) 3, 7, false,
                new SimpleRecord(1001L, "k1".getBytes(StandardCharsets.UTF_8), largeValue, headers),
                new SimpleRecord(1002L, "k2".getBytes(StandardCharsets.UTF_8), atThreshold, headers),
                new SimpleRecord(1003L, "k3".getBytes(StandardCharsets.UTF_8), underThreshold),
                new SimpleRecord(1004L, "k4".getBytes(StandardCharsets.UTF_8), (byte[]) null),
                new SimpleRecord(1005L, "k5".getBytes(StandardCharsets.UTF_8), emptyValue)
        );

        ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0, input);
        RequestFilterResult produceResult = runProduce(produce);

        assertFalse(produceResult.shortCircuitResponse());
        assertFalse(produceResult.closeConnection());
        assertEquals(1, store.putCount());

        MemoryRecords forwarded = (MemoryRecords) produce.topicData().iterator().next()
                .partitionData().getFirst().records();
        RecordBatch producedBatch = forwarded.batches().iterator().next();
        assertEquals(CompressionType.GZIP, producedBatch.compressionType());
        assertEquals(42L, producedBatch.producerId());
        assertEquals((short) 3, producedBatch.producerEpoch());
        assertEquals(7, producedBatch.baseSequence());

        List<Record> producedRecords = collectRecords(forwarded);
        assertEquals(5, producedRecords.size());

        // Record 0 was replaced with a KRC1 envelope; metadata stays intact.
        ClaimCheckEnvelope env = codec.decode(toBytes(producedRecords.get(0).value())).orElseThrow();
        assertEquals(250, env.originalSize());
        assertEquals(ORDERS_STORAGE_ID, env.storageId());
        assertArrayEquals(ClaimCheckFilter.sha256(largeValue), env.sha256());
        assertArrayEquals("k1".getBytes(StandardCharsets.UTF_8), toBytes(producedRecords.get(0).key()));
        assertEquals(1001L, producedRecords.get(0).timestamp());
        assertEquals(1, producedRecords.get(0).headers().length);
        assertEquals("trace-id", producedRecords.get(0).headers()[0].key());
        assertArrayEquals("abc-123".getBytes(StandardCharsets.UTF_8), producedRecords.get(0).headers()[0].value());

        // Records 1-4 (at threshold, under threshold, tombstone, empty) remain unchanged.
        assertArrayEquals(atThreshold, toBytes(producedRecords.get(1).value()));
        assertArrayEquals(underThreshold, toBytes(producedRecords.get(2).value()));
        assertNull(producedRecords.get(3).value());
        assertArrayEquals(emptyValue, toBytes(producedRecords.get(4).value()));

        // Verify content-addressed object key in the team's bucket.
        String expectedKey = "claim-checks/" + ORDERS_TOPIC + "/" + hex(env.sha256());
        assertTrue(store.contains(ORDERS_BUCKET, expectedKey));

        // Fetch restores the large value while preserving all other records and batch metadata.
        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, Uuid.ZERO_UUID, 0, forwarded);
        ResponseFilterResult fetchResult = runFetch(fetch);
        assertFalse(fetchResult.closeConnection());

        FetchResponseData.PartitionData fetchedPart = fetch.responses().getFirst().partitions().getFirst();
        assertEquals(Errors.NONE.code(), fetchedPart.errorCode());
        MemoryRecords restored = (MemoryRecords) fetchedPart.records();
        RecordBatch restoredBatch = restored.batches().iterator().next();
        assertEquals(CompressionType.GZIP, restoredBatch.compressionType());
        assertEquals(42L, restoredBatch.producerId());
        assertEquals((short) 3, restoredBatch.producerEpoch());
        assertEquals(7, restoredBatch.baseSequence());

        List<Record> restoredRecords = collectRecords(restored);
        assertEquals(5, restoredRecords.size());
        assertArrayEquals(largeValue, toBytes(restoredRecords.get(0).value()));
        assertArrayEquals("k1".getBytes(StandardCharsets.UTF_8), toBytes(restoredRecords.get(0).key()));
        assertEquals(1001L, restoredRecords.get(0).timestamp());
        assertEquals("trace-id", restoredRecords.get(0).headers()[0].key());
        assertArrayEquals(atThreshold, toBytes(restoredRecords.get(1).value()));
        assertArrayEquals(underThreshold, toBytes(restoredRecords.get(2).value()));
        assertNull(restoredRecords.get(3).value());
        assertArrayEquals(emptyValue, toBytes(restoredRecords.get(4).value()));
    }

    @Test
    void respectsPerMappingThresholdWithoutAllowingItToRaiseMaxValueBytes() {
        // Payments mapping has thresholdBytes=50 (lower than default 100).
        byte[] size60 = bytesOf('P', 60);
        byte[] size50 = bytesOf('Q', 50);

        MemoryRecords records = buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                new SimpleRecord(1L, null, size60),
                new SimpleRecord(2L, null, size50));
        ProduceRequestData produce = produceRequest((short) -1, PAYMENTS_TOPIC, 0, records);
        RequestFilterResult result = runProduce(produce);

        assertFalse(result.shortCircuitResponse());
        assertEquals(1, store.putCount());
        List<Record> out = collectRecords((MemoryRecords) produce.topicData().iterator().next()
                .partitionData().getFirst().records());
        assertTrue(codec.decode(toBytes(out.get(0).value())).isPresent());
        assertArrayEquals(size50, toBytes(out.get(1).value()));

        // Mapping threshold > maxValueBytes still fails produce with MESSAGE_TOO_LARGE when > maxValueBytes.
        try (StorageResolver highThresholdResolver = createResolver(
                List.of(rawMapping("team-orders", "orders-high", List.of("orders.*"),
                        ORDERS_BUCKET, 5000L, "active")),
                List.of(new TopicOwnership("team-orders", List.of("orders.*"))))) {
            var strictFilter = new ClaimCheckFilter(
                    highThresholdResolver, store, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, null);
            MemoryRecords oversize = buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                    new SimpleRecord(1L, null, bytesOf('X', (int) MAX_VALUE_BYTES + 1)));
            ProduceRequestData oversizeReq = produceRequest((short) -1, ORDERS_TOPIC, 0, oversize);
            RequestHeaderData header = new RequestHeaderData().setCorrelationId(9);
            RequestFilterResult oversizeResult = strictFilter.onProduceRequest(
                    (short) 9, header, oversizeReq, MockFilterContext.builder(header, oversizeReq).build()
            ).toCompletableFuture().join();

            assertTrue(oversizeResult.shortCircuitResponse());
            ProduceResponseData resp = assertInstanceOf(ProduceResponseData.class, oversizeResult.message());
            assertEquals(Errors.MESSAGE_TOO_LARGE.code(),
                    resp.responses().iterator().next().partitionResponses().getFirst().errorCode());
            assertEquals(1, store.putCount()); // no extra upload attempted
        }
    }

    @Test
    void preservesControlBatchesAndMultiBatchMembershipOnProduceAndFetch() {
        byte[] large = bytesOf('M', 200);
        byte[] small = bytesOf('S', 10);

        var out = new ByteBufferOutputStream(2048);
        var builder = new BatchAwareMemoryRecordsBuilder(out);
        builder.addBatch(RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, TimestampType.CREATE_TIME,
                0L, RecordBatch.NO_TIMESTAMP, 99L, (short) 1, 0, true, false, 0, RecordBatch.NO_TIMESTAMP);
        builder.appendWithOffset(0L, 100L, "k0".getBytes(StandardCharsets.UTF_8), large, Record.EMPTY_HEADERS);
        builder.addBatch(RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, TimestampType.CREATE_TIME,
                1L, RecordBatch.NO_TIMESTAMP, 99L, (short) 1, 1, true, false, 0, RecordBatch.NO_TIMESTAMP);
        builder.appendWithOffset(1L, 101L, "k1".getBytes(StandardCharsets.UTF_8), small, Record.EMPTY_HEADERS);
        // Append a transactional control batch (COMMIT marker).
        MemoryRecords control = MemoryRecords.withEndTransactionMarker(
                2L, 102L, 0, 99L, (short) 1, new EndTransactionMarker(ControlRecordType.COMMIT, 0));
        for (var controlBatch : control.batches()) {
            builder.writeBatch(controlBatch);
        }
        MemoryRecords multiBatch = builder.build();

        ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0, multiBatch);
        runProduce(produce);
        MemoryRecords produced = (MemoryRecords) produce.topicData().iterator().next()
                .partitionData().getFirst().records();

        List<RecordBatch> producedBatches = collectBatches(produced);
        assertEquals(3, producedBatches.size());
        assertFalse(producedBatches.get(0).isControlBatch());
        assertTrue(producedBatches.get(0).isTransactional());
        assertFalse(producedBatches.get(1).isControlBatch());
        assertTrue(producedBatches.get(2).isControlBatch());

        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, Uuid.ZERO_UUID, 0, produced);
        runFetch(fetch);
        MemoryRecords restored = (MemoryRecords) fetch.responses().getFirst().partitions().getFirst().records();

        List<RecordBatch> restoredBatches = collectBatches(restored);
        assertEquals(3, restoredBatches.size());
        assertTrue(restoredBatches.get(2).isControlBatch());
        assertArrayEquals(large, toBytes(restoredBatches.get(0).iterator().next().value()));
        assertArrayEquals(small, toBytes(restoredBatches.get(1).iterator().next().value()));
    }

    @Test
    void passesThroughUnmappedTopicsUnchanged() {
        byte[] large = bytesOf('U', 500);
        MemoryRecords input = buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                new SimpleRecord(1L, null, large));
        ProduceRequestData produce = produceRequest((short) -1, UNMAPPED_TOPIC, 0, input);

        RequestFilterResult result = runProduce(produce);
        assertFalse(result.shortCircuitResponse());
        assertEquals(0, store.putCount());
        assertArrayEquals(large, toBytes(collectRecords((MemoryRecords) produce.topicData().iterator().next()
                .partitionData().getFirst().records()).getFirst().value()));
    }

    @Test
    void conflictingActiveMappingsFailProduceWithRequestTimedOut() {
        try (StorageResolver conflictResolver = createResolver(
                List.of(
                        rawMapping("team-orders", "orders-a", List.of("orders.large"), ORDERS_BUCKET, null, "active"),
                        rawMapping("team-orders", "orders-b", List.of("orders.*"), ORDERS_BUCKET, null, "active")
                ),
                List.of(new TopicOwnership("team-orders", List.of("orders.*"))))) {
            var conflictFilter = new ClaimCheckFilter(
                    conflictResolver, store, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, null);
            MemoryRecords input = buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                    new SimpleRecord(1L, null, bytesOf('C', 200)));
            ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0, input);
            RequestHeaderData header = new RequestHeaderData().setCorrelationId(1);
            RequestFilterResult result = conflictFilter.onProduceRequest(
                    (short) 9, header, produce, MockFilterContext.builder(header, produce).build()
            ).toCompletableFuture().join();

            assertTrue(result.shortCircuitResponse());
            assertEquals(0, store.putCount());
            ProduceResponseData resp = assertInstanceOf(ProduceResponseData.class, result.message());
            assertEquals(Errors.REQUEST_TIMED_OUT.code(),
                    resp.responses().iterator().next().partitionResponses().getFirst().errorCode());
        }
    }

    @Test
    void readOnlyMappingIsIgnoredOnProduceAndRestoresOnFetch() {
        byte[] payload = bytesOf('R', 200);
        byte[] digest = ClaimCheckFilter.sha256(payload);
        StorageMapping readOnlyMapping = StorageMapping.fromRaw(
                rawMapping("team-orders", "orders-legacy", List.of("orders.*"), ORDERS_BUCKET, null, "readOnly"));
        store.put(ClaimCheckFilter.toStorageTarget(readOnlyMapping, ORDERS_TOPIC),
                ClaimCheckFilter.deriveObjectKey(readOnlyMapping, ORDERS_TOPIC, digest), payload)
                .toCompletableFuture().join();

        try (StorageResolver readOnlyResolver = createResolver(
                List.of(rawMapping("team-orders", "orders-legacy", List.of("orders.*"),
                        ORDERS_BUCKET, null, "readOnly")),
                List.of(new TopicOwnership("team-orders", List.of("orders.*"))))) {
            var roFilter = new ClaimCheckFilter(
                    readOnlyResolver, store, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, null);

            // Produce passes through without offloading.
            ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0,
                    buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                            new SimpleRecord(1L, null, payload)));
            RequestHeaderData reqHeader = new RequestHeaderData().setCorrelationId(2);
            RequestFilterResult prodRes = roFilter.onProduceRequest(
                    (short) 9, reqHeader, produce, MockFilterContext.builder(reqHeader, produce).build()
            ).toCompletableFuture().join();
            assertFalse(prodRes.shortCircuitResponse());
            assertEquals(1, store.putCount()); // still only the pre-seeded put

            // Fetch restores using the readOnly mapping.
            byte[] envelopeBytes = codec.encode(new ClaimCheckEnvelope(payload.length, digest, "orders-legacy"));
            FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, Uuid.ZERO_UUID, 0,
                    buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                            new SimpleRecord(1L, null, envelopeBytes)));
            ResponseHeaderData respHeader = new ResponseHeaderData().setCorrelationId(3);
            roFilter.onFetchResponse((short) 12, respHeader, fetch,
                    MockFilterContext.builder(respHeader, fetch).build()).toCompletableFuture().join();

            FetchResponseData.PartitionData part = fetch.responses().getFirst().partitions().getFirst();
            assertEquals(Errors.NONE.code(), part.errorCode());
            assertArrayEquals(payload, toBytes(collectRecords((MemoryRecords) part.records()).getFirst().value()));
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void failedUploadShortCircuitsProduceWithRequestTimedOut(ObjectStoreException.Reason reason) {
        store.failAllPuts(reason);
        ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                        new SimpleRecord(1L, null, bytesOf('F', 200))));

        RequestFilterResult result = runProduce(produce);
        assertTrue(result.shortCircuitResponse());
        assertFalse(result.closeConnection());
        ProduceResponseData resp = assertInstanceOf(ProduceResponseData.class, result.message());
        assertEquals(Errors.REQUEST_TIMED_OUT.code(),
                resp.responses().iterator().next().partitionResponses().getFirst().errorCode());
    }

    @Test
    void failedProduceWithAcksZeroClosesConnectionWithoutResponse() {
        store.failAllPuts(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE);
        ProduceRequestData produce = produceRequest((short) 0, ORDERS_TOPIC, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                        new SimpleRecord(1L, null, bytesOf('Z', 200))));

        // Use real RequestFilterResultBuilderImpl to confirm message() is null (never forwarded)
        // and closeConnection() is true (no short-circuit response sent on acks=0).
        RequestHeaderData header = new RequestHeaderData().setCorrelationId(44);
        MockFilterContext delegate = MockFilterContext.builder(header, produce).build();
        io.kroxylicious.proxy.filter.FilterContext realResultContext =
                (io.kroxylicious.proxy.filter.FilterContext) java.lang.reflect.Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] { io.kroxylicious.proxy.filter.FilterContext.class },
                        (proxy, method, args) -> {
                            if ("requestFilterResultBuilder".equals(method.getName())) {
                                return new io.kroxylicious.proxy.internal.filter.RequestFilterResultBuilderImpl();
                            }
                            return method.invoke(delegate, args);
                        }
                );

        RequestFilterResult result = filter.onProduceRequest((short) 9, header, produce, realResultContext)
                .toCompletableFuture().join();
        assertTrue(result.closeConnection());
        assertFalse(result.shortCircuitResponse());
        assertNull(result.message());
    }

    @Test
    void produceValueExceedingMaxValueBytesReturnsMessageTooLarge() {
        ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false,
                        new SimpleRecord(1L, null, bytesOf('L', (int) MAX_VALUE_BYTES + 1))));

        RequestFilterResult result = runProduce(produce);
        assertTrue(result.shortCircuitResponse());
        assertEquals(0, store.putCount());
        ProduceResponseData resp = assertInstanceOf(ProduceResponseData.class, result.message());
        assertEquals(Errors.MESSAGE_TOO_LARGE.code(),
                resp.responses().iterator().next().partitionResponses().getFirst().errorCode());
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void failedDownloadMapsToDocumentedFetchErrorCodeAndClearsOnlyAffectedPartition(ObjectStoreException.Reason reason) {
        byte[] payloadA = bytesOf('A', 200);
        byte[] payloadB = bytesOf('B', 200);
        byte[] envA = offloadAndGetEnvelope(ORDERS_TOPIC, payloadA);
        byte[] envB = offloadAndGetEnvelope(PAYMENTS_TOPIC, payloadB);

        store.failGetForBucket(ORDERS_BUCKET, reason);

        FetchResponseData fetch = new FetchResponseData();
        fetch.responses().add(topicFetch(ORDERS_TOPIC, Uuid.ZERO_UUID, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(1L, null, envA))));
        fetch.responses().add(topicFetch(PAYMENTS_TOPIC, Uuid.ZERO_UUID, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(2L, null, envB))));

        runFetch(fetch);

        FetchResponseData.PartitionData failedPart = fetch.responses().get(0).partitions().getFirst();
        Errors expected = reason == ObjectStoreException.Reason.NOT_FOUND
                ? Errors.CORRUPT_MESSAGE
                : Errors.UNKNOWN_SERVER_ERROR;
        assertEquals(expected.code(), failedPart.errorCode());
        assertEquals(0, ((MemoryRecords) failedPart.records()).sizeInBytes());

        // Sibling topic/partition succeeds independently.
        FetchResponseData.PartitionData okPart = fetch.responses().get(1).partitions().getFirst();
        assertEquals(Errors.NONE.code(), okPart.errorCode());
        assertArrayEquals(payloadB, toBytes(collectRecords((MemoryRecords) okPart.records()).getFirst().value()));
    }

    @Test
    void fetchRejectsMalformedEnvelopeDigestMismatchSizeMismatchUnknownIdWrongTopicAndOversizedDeclaration() {
        byte[] payload = bytesOf('D', 200);
        byte[] validEnv = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        byte[] digest = ClaimCheckFilter.sha256(payload);
        String key = "claim-checks/" + ORDERS_TOPIC + "/" + hex(digest);

        // 1. Malformed KRC1 envelope -> CORRUPT_MESSAGE
        byte[] malformed = new byte[] { 'K', 'R', 'C', '1', 0x09 };
        assertFetchError(ORDERS_TOPIC, malformed, Errors.CORRUPT_MESSAGE);

        // 2. Declared size > maxValueBytes -> CORRUPT_MESSAGE without calling ObjectStore.get
        int getsBefore = store.getCount();
        byte[] tooLargeDeclared = codec.encode(
                new ClaimCheckEnvelope(MAX_VALUE_BYTES + 1, digest, ORDERS_STORAGE_ID));
        assertFetchError(ORDERS_TOPIC, tooLargeDeclared, Errors.CORRUPT_MESSAGE);
        assertEquals(getsBefore, store.getCount());

        // 3. Unknown storage ID -> UNKNOWN_SERVER_ERROR
        byte[] unknownIdEnv = codec.encode(new ClaimCheckEnvelope(payload.length, digest, "unknown-store"));
        assertFetchError(ORDERS_TOPIC, unknownIdEnv, Errors.UNKNOWN_SERVER_ERROR);

        // 4. Known storage ID covering a DIFFERENT topic -> CORRUPT_MESSAGE
        byte[] wrongTopicEnv = codec.encode(new ClaimCheckEnvelope(payload.length, digest, PAYMENTS_STORAGE_ID));
        assertFetchError(ORDERS_TOPIC, wrongTopicEnv, Errors.CORRUPT_MESSAGE);

        // 5. Digest mismatch (same length, corrupted byte) -> CORRUPT_MESSAGE
        byte[] badDigestBytes = payload.clone();
        badDigestBytes[0] = 'X';
        store.corrupt(ORDERS_BUCKET, key, badDigestBytes);
        assertFetchError(ORDERS_TOPIC, validEnv, Errors.CORRUPT_MESSAGE);

        // 6. Length mismatch (truncated download) -> CORRUPT_MESSAGE
        store.corrupt(ORDERS_BUCKET, key, Arrays.copyOf(payload, 50));
        assertFetchError(ORDERS_TOPIC, validEnv, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void resolvesFetchV13TopicIdsViaFilterContextAndFailsClosedOnLookupFailure() {
        byte[] payload = bytesOf('T', 200);
        byte[] env = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        Uuid topicId = Uuid.randomUuid();

        // Successful topicId -> topic name mapping restores the record.
        FetchResponseData fetchOk = fetchResponse("", topicId, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(1L, null, env)));
        ResponseHeaderData header = new ResponseHeaderData().setCorrelationId(11);
        MockFilterContext okContext = MockFilterContext.builder(header, fetchOk)
                .withTopicName(topicId, ORDERS_TOPIC)
                .build();
        filter.onFetchResponse((short) 13, header, fetchOk, okContext).toCompletableFuture().join();

        FetchResponseData.PartitionData partOk = fetchOk.responses().getFirst().partitions().getFirst();
        assertEquals(Errors.NONE.code(), partOk.errorCode());
        assertArrayEquals(payload, toBytes(collectRecords((MemoryRecords) partOk.records()).getFirst().value()));

        // Failed topicId lookup fails closed with UNKNOWN_SERVER_ERROR and empty records.
        Uuid missingId = Uuid.randomUuid();
        FetchResponseData fetchFail = fetchResponse("", missingId, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(1L, null, env)));
        MockFilterContext failContext = MockFilterContext.builder(header, fetchFail)
                .withTopicNameError(missingId, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID, "unknown"))
                .build();
        filter.onFetchResponse((short) 13, header, fetchFail, failContext).toCompletableFuture().join();

        FetchResponseData.PartitionData partFail = fetchFail.responses().getFirst().partitions().getFirst();
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), partFail.errorCode());
        assertEquals(0, ((MemoryRecords) partFail.records()).sizeInBytes());
    }

    @Test
    void returnsIncompleteCompletionStageWithoutBlockingDuringAsyncUploadAndDownload() {
        store.delayPuts(true);
        store.delayGets(true);

        byte[] payload = bytesOf('W', 200);
        ProduceRequestData produce = produceRequest((short) -1, ORDERS_TOPIC, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(1L, null, payload)));
        RequestHeaderData reqHeader = new RequestHeaderData().setCorrelationId(20);
        CompletionStage<RequestFilterResult> produceStage = filter.onProduceRequest(
                (short) 9, reqHeader, produce, MockFilterContext.builder(reqHeader, produce).build());

        assertFalse(produceStage.toCompletableFuture().isDone());
        assertEquals(1, store.pendingPutCount());

        assertTrue(store.completeNextPendingPut());
        RequestFilterResult produceResult = produceStage.toCompletableFuture().join();
        assertFalse(produceResult.shortCircuitResponse());

        MemoryRecords produced = (MemoryRecords) produce.topicData().iterator().next()
                .partitionData().getFirst().records();
        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, Uuid.ZERO_UUID, 0, produced);
        ResponseHeaderData respHeader = new ResponseHeaderData().setCorrelationId(21);
        CompletionStage<ResponseFilterResult> fetchStage = filter.onFetchResponse(
                (short) 12, respHeader, fetch, MockFilterContext.builder(respHeader, fetch).build());

        assertFalse(fetchStage.toCompletableFuture().isDone());
        assertEquals(1, store.pendingGetCount());

        assertTrue(store.completeNextPendingGet());
        fetchStage.toCompletableFuture().join();

        MemoryRecords restored = (MemoryRecords) fetch.responses().getFirst().partitions().getFirst().records();
        assertArrayEquals(payload, toBytes(collectRecords(restored).getFirst().value()));
    }

    private void assertFetchError(String topic, byte[] rawValue, Errors expectedError) {
        FetchResponseData fetch = fetchResponse(topic, Uuid.ZERO_UUID, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(1L, null, rawValue)));
        runFetch(fetch);
        FetchResponseData.PartitionData part = fetch.responses().getFirst().partitions().getFirst();
        assertEquals(expectedError.code(), part.errorCode());
        assertEquals(0, ((MemoryRecords) part.records()).sizeInBytes());
    }

    private byte[] offloadAndGetEnvelope(String topic, byte[] payload) {
        ProduceRequestData produce = produceRequest((short) -1, topic, 0,
                buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, new SimpleRecord(1L, null, payload)));
        RequestFilterResult res = runProduce(produce);
        assertFalse(res.shortCircuitResponse());
        MemoryRecords forwarded = (MemoryRecords) produce.topicData().iterator().next()
                .partitionData().getFirst().records();
        return toBytes(collectRecords(forwarded).getFirst().value());
    }

    private RequestFilterResult runProduce(ProduceRequestData request) {
        RequestHeaderData header = new RequestHeaderData().setCorrelationId(1);
        return filter.onProduceRequest(
                (short) 9, header, request, MockFilterContext.builder(header, request).build()
        ).toCompletableFuture().join();
    }

    private ResponseFilterResult runFetch(FetchResponseData response) {
        ResponseHeaderData header = new ResponseHeaderData().setCorrelationId(2);
        return filter.onFetchResponse(
                (short) 12, header, response, MockFilterContext.builder(header, response).build()
        ).toCompletableFuture().join();
    }

    private static ProduceRequestData produceRequest(short acks, String topic, int partition, MemoryRecords records) {
        var request = new ProduceRequestData().setAcks(acks).setTimeoutMs(5000);
        var topicData = new ProduceRequestData.TopicProduceData().setName(topic);
        topicData.partitionData().add(
                new ProduceRequestData.PartitionProduceData().setIndex(partition).setRecords(records));
        request.topicData().add(topicData);
        return request;
    }

    private static FetchResponseData fetchResponse(String topic, Uuid topicId, int partition, MemoryRecords records) {
        var response = new FetchResponseData();
        response.responses().add(topicFetch(topic, topicId, partition, records));
        return response;
    }

    private static FetchResponseData.FetchableTopicResponse topicFetch(
            String topic, Uuid topicId, int partition, MemoryRecords records) {
        var topicResp = new FetchResponseData.FetchableTopicResponse()
                .setTopic(topic)
                .setTopicId(topicId);
        topicResp.partitions().add(
                new FetchResponseData.PartitionData()
                        .setPartitionIndex(partition)
                        .setErrorCode(Errors.NONE.code())
                        .setRecords(records));
        return topicResp;
    }

    private static MemoryRecords buildRecords(
            CompressionType compressionType,
            long producerId,
            short producerEpoch,
            int baseSequence,
            boolean transactional,
            SimpleRecord... records
    ) {
        var out = new ByteBufferOutputStream(2048);
        var builder = new BatchAwareMemoryRecordsBuilder(out);
        builder.addBatch(
                RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.of(compressionType).build(),
                TimestampType.CREATE_TIME,
                0L,
                RecordBatch.NO_TIMESTAMP,
                producerId,
                producerEpoch,
                baseSequence,
                transactional,
                false,
                0,
                RecordBatch.NO_TIMESTAMP
        );
        long offset = 0L;
        for (SimpleRecord rec : records) {
            builder.appendWithOffset(offset++, rec.timestamp(), rec.key(), rec.value(), rec.headers());
        }
        return builder.build();
    }

    private static List<Record> collectRecords(MemoryRecords records) {
        List<Record> list = new ArrayList<>();
        for (RecordBatch batch : records.batches()) {
            for (Record rec : batch) {
                list.add(rec);
            }
        }
        return list;
    }

    private static List<RecordBatch> collectBatches(MemoryRecords records) {
        List<RecordBatch> list = new ArrayList<>();
        for (RecordBatch batch : records.batches()) {
            list.add(batch);
        }
        return list;
    }

    private static StorageResolver createResolver(
            List<RawStorageMapping> mappings,
            List<TopicOwnership> ownershipRules
    ) {
        MappingSource staticSource = new MappingSource() {
            @Override
            public List<RawStorageMapping> load() {
                return mappings;
            }

            @Override
            public void watch(MappingChangeListener listener) {
            }

            @Override
            public void close() {
            }
        };
        return new StorageResolver(staticSource, ownershipRules);
    }

    private static RawStorageMapping rawMapping(
            String namespace,
            String name,
            List<String> topics,
            String bucketName,
            Long thresholdBytes,
            String state
    ) {
        return new RawStorageMapping(
                namespace,
                name,
                topics,
                bucketName,
                "eu-west-1",
                "arn:aws:iam::111122223333:role/claim-check/" + name,
                "example-external-id-change-me",
                "claim-checks/",
                thresholdBytes,
                state
        );
    }

    private static byte[] bytesOf(char ch, int length) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, (byte) ch);
        return bytes;
    }

    private static byte[] toBytes(ByteBuffer buf) {
        assertNotNull(buf);
        byte[] bytes = new byte[buf.remaining()];
        buf.duplicate().get(bytes);
        return bytes;
    }

    private static String hex(byte[] bytes) {
        return java.util.HexFormat.of().formatHex(bytes);
    }
}
