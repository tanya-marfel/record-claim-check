/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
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
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.metadata.TopicNameMappingException;
import io.kroxylicious.proxy.internal.filter.RequestFilterResultBuilderImpl;
import io.kroxylicious.testing.filter.context.MockFilterContext;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.StorageMapping;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.mapping.TopicOwnership;
import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.RawStorageMapping;
import io.github.tm.claimcheck.spi.StorageTarget;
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
    private static final List<TopicOwnership> ORDERS_OWNERSHIP =
            List.of(new TopicOwnership("team-orders", List.of("orders.*")));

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
        filter = newFilter(resolver, store);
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
        Header[] headers = { new RecordHeader("trace-id", utf8("abc-123")) };

        MemoryRecords input = buildRecords(
                CompressionType.GZIP, 42L, (short) 3, 7, false,
                new SimpleRecord(1001L, utf8("k1"), largeValue, headers),
                new SimpleRecord(1002L, utf8("k2"), atThreshold, headers),
                new SimpleRecord(1003L, utf8("k3"), underThreshold),
                new SimpleRecord(1004L, utf8("k4"), (byte[]) null),
                new SimpleRecord(1005L, utf8("k5"), emptyValue)
        );

        ProduceRequestData produce = produceRequest(ORDERS_TOPIC, input);
        RequestFilterResult produceResult = runProduce(filter, produce);

        assertFalse(produceResult.shortCircuitResponse());
        assertFalse(produceResult.closeConnection());
        assertEquals(1, store.putCount());

        MemoryRecords forwarded = firstProducedRecords(produce);
        assertBatchMetadata(forwarded, CompressionType.GZIP, 42L, (short) 3, 7);

        List<Record> producedRecords = collectRecords(forwarded);
        assertEquals(5, producedRecords.size());

        ClaimCheckEnvelope env = codec.decode(toBytes(producedRecords.get(0).value())).orElseThrow();
        assertEquals(250, env.originalSize());
        assertEquals(ORDERS_STORAGE_ID, env.storageId());
        assertArrayEquals(ClaimCheckSupport.sha256(largeValue), env.sha256());
        assertArrayEquals(utf8("k1"), toBytes(producedRecords.get(0).key()));
        assertEquals(1001L, producedRecords.get(0).timestamp());
        assertEquals(1, producedRecords.get(0).headers().length);
        assertEquals("trace-id", producedRecords.get(0).headers()[0].key());
        assertArrayEquals(utf8("abc-123"), producedRecords.get(0).headers()[0].value());
        assertUnchangedTailRecords(producedRecords, atThreshold, underThreshold, emptyValue);
        assertTrue(store.contains(ORDERS_BUCKET, objectKey(ORDERS_TOPIC, env.sha256())));

        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, forwarded);
        ResponseFilterResult fetchResult = runFetch(filter, fetch);
        assertFalse(fetchResult.closeConnection());

        FetchResponseData.PartitionData fetchedPart = firstFetchedPartition(fetch);
        assertEquals(Errors.NONE.code(), fetchedPart.errorCode());

        MemoryRecords restored = (MemoryRecords) fetchedPart.records();
        assertBatchMetadata(restored, CompressionType.GZIP, 42L, (short) 3, 7);

        List<Record> restoredRecords = collectRecords(restored);
        assertEquals(5, restoredRecords.size());
        assertArrayEquals(largeValue, toBytes(restoredRecords.get(0).value()));
        assertArrayEquals(utf8("k1"), toBytes(restoredRecords.get(0).key()));
        assertEquals(1001L, restoredRecords.get(0).timestamp());
        assertEquals("trace-id", restoredRecords.get(0).headers()[0].key());
        assertUnchangedTailRecords(restoredRecords, atThreshold, underThreshold, emptyValue);
    }

    @Test
    void respectsPerMappingThresholdWithoutAllowingItToRaiseMaxValueBytes() {
        byte[] size60 = bytesOf('P', 60);
        byte[] size50 = bytesOf('Q', 50);

        ProduceRequestData produce = produceRequest(PAYMENTS_TOPIC,
                records(new SimpleRecord(1L, null, size60), new SimpleRecord(2L, null, size50)));
        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        assertEquals(1, store.putCount());

        List<Record> out = collectRecords(firstProducedRecords(produce));
        assertTrue(codec.decode(toBytes(out.get(0).value())).isPresent());
        assertArrayEquals(size50, toBytes(out.get(1).value()));

        try (StorageResolver highThresholdResolver = createResolver(
                List.of(rawMapping("team-orders", "orders-high", List.of("orders.*"),
                        ORDERS_BUCKET, 5000L, "active")),
                ORDERS_OWNERSHIP)) {
            ClaimCheckFilter strictFilter = newFilter(highThresholdResolver, store);
            ProduceRequestData oversizeReq = produceRequest(ORDERS_TOPIC,
                    singleRecord(bytesOf('X', (int) MAX_VALUE_BYTES + 1)));

            RequestFilterResult oversizeResult = runProduce(strictFilter, oversizeReq);
            assertEquals(Errors.MESSAGE_TOO_LARGE.code(), firstProduceErrorCode(oversizeResult));
            assertEquals(1, store.putCount());
        }
    }

    @Test
    void preservesControlBatchesAndMultiBatchMembershipOnProduceAndFetch() {
        byte[] large = bytesOf('M', 200);
        byte[] small = bytesOf('S', 10);

        MemoryRecords multiBatch = buildTransactionalMultiBatch(large, small);
        ProduceRequestData produce = produceRequest(ORDERS_TOPIC, multiBatch);
        runProduce(filter, produce);

        MemoryRecords produced = firstProducedRecords(produce);
        List<RecordBatch> producedBatches = collectBatches(produced);
        assertEquals(3, producedBatches.size());
        assertFalse(producedBatches.get(0).isControlBatch());
        assertTrue(producedBatches.get(0).isTransactional());
        assertFalse(producedBatches.get(1).isControlBatch());
        assertTrue(producedBatches.get(2).isControlBatch());

        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, produced);
        runFetch(filter, fetch);

        List<RecordBatch> restoredBatches = collectBatches((MemoryRecords) firstFetchedPartition(fetch).records());
        assertEquals(3, restoredBatches.size());
        assertTrue(restoredBatches.get(2).isControlBatch());
        assertArrayEquals(large, toBytes(restoredBatches.get(0).iterator().next().value()));
        assertArrayEquals(small, toBytes(restoredBatches.get(1).iterator().next().value()));
    }

    @Test
    void passesThroughUnmappedTopicsUnchanged() {
        byte[] large = bytesOf('U', 500);
        ProduceRequestData produce = produceRequest(UNMAPPED_TOPIC, singleRecord(large));

        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        assertEquals(0, store.putCount());
        assertArrayEquals(large, toBytes(collectRecords(firstProducedRecords(produce)).getFirst().value()));
    }

    @Test
    void conflictingActiveMappingsFailProduceWithRequestTimedOut() {
        try (StorageResolver conflictResolver = createResolver(
                List.of(
                        rawMapping("team-orders", "orders-a", List.of("orders.large"), ORDERS_BUCKET, null, "active"),
                        rawMapping("team-orders", "orders-b", List.of("orders.*"), ORDERS_BUCKET, null, "active")
                ),
                ORDERS_OWNERSHIP)) {
            ClaimCheckFilter conflictFilter = newFilter(conflictResolver, store);
            ProduceRequestData produce = produceRequest(ORDERS_TOPIC, singleRecord(bytesOf('C', 200)));

            RequestFilterResult result = runProduce(conflictFilter, produce);
            assertEquals(Errors.REQUEST_TIMED_OUT.code(), firstProduceErrorCode(result));
            assertEquals(0, store.putCount());
        }
    }

    @Test
    void readOnlyMappingIsIgnoredOnProduceAndRestoresOnFetch() {
        byte[] payload = bytesOf('R', 200);
        byte[] digest = ClaimCheckSupport.sha256(payload);
        StorageMapping readOnlyMapping = StorageMapping.fromRaw(
                rawMapping("team-orders", "orders-legacy", List.of("orders.*"), ORDERS_BUCKET, null, "readOnly"));
        store.put(ClaimCheckSupport.toStorageTarget(readOnlyMapping, ORDERS_TOPIC),
                ClaimCheckSupport.deriveObjectKey(readOnlyMapping, ORDERS_TOPIC, digest), payload)
                .toCompletableFuture().join();

        try (StorageResolver readOnlyResolver = createResolver(
                List.of(rawMapping("team-orders", "orders-legacy", List.of("orders.*"),
                        ORDERS_BUCKET, null, "readOnly")),
                ORDERS_OWNERSHIP)) {
            ClaimCheckFilter roFilter = newFilter(readOnlyResolver, store);

            ProduceRequestData produce = produceRequest(ORDERS_TOPIC, singleRecord(payload));
            assertFalse(runProduce(roFilter, produce).shortCircuitResponse());
            assertEquals(1, store.putCount());

            byte[] envelopeBytes = codec.encode(new ClaimCheckEnvelope(payload.length, digest, "orders-legacy"));
            FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, singleRecord(envelopeBytes));
            runFetch(roFilter, fetch);

            FetchResponseData.PartitionData part = firstFetchedPartition(fetch);
            assertEquals(Errors.NONE.code(), part.errorCode());
            assertArrayEquals(payload, toBytes(collectRecords((MemoryRecords) part.records()).getFirst().value()));
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void failedUploadShortCircuitsProduceWithRequestTimedOut(ObjectStoreException.Reason reason) {
        store.failAllPuts(reason);
        ProduceRequestData produce = produceRequest(ORDERS_TOPIC, singleRecord(bytesOf('F', 200)));

        RequestFilterResult result = runProduce(filter, produce);
        assertFalse(result.closeConnection());
        assertEquals(Errors.REQUEST_TIMED_OUT.code(), firstProduceErrorCode(result));
    }

    @Test
    void failedProduceWithAcksZeroClosesConnectionWithoutResponse() {
        store.failAllPuts(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE);
        ProduceRequestData produce = produceRequest((short) 0, ORDERS_TOPIC, 0, singleRecord(bytesOf('Z', 200)));
        RequestHeaderData header = new RequestHeaderData().setCorrelationId(44);

        RequestFilterResult result = filter.onProduceRequest(
                (short) 9, header, produce, realResultContext(header, produce)).toCompletableFuture().join();

        assertTrue(result.closeConnection());
        assertFalse(result.shortCircuitResponse());
        assertNull(result.message());
    }

    @Test
    void produceValueExceedingMaxValueBytesReturnsMessageTooLarge() {
        ProduceRequestData produce = produceRequest(ORDERS_TOPIC,
                singleRecord(bytesOf('L', (int) MAX_VALUE_BYTES + 1)));

        RequestFilterResult result = runProduce(filter, produce);
        assertEquals(Errors.MESSAGE_TOO_LARGE.code(), firstProduceErrorCode(result));
        assertEquals(0, store.putCount());
    }

    @Test
    void nullStageFromBrokenObjectStoreFailsClosedOnProduceAndFetch() {
        byte[] payload = bytesOf('N', 200);
        byte[] validEnv = offloadAndGetEnvelope(ORDERS_TOPIC, payload);

        ObjectStore brokenStore = new ObjectStore() {
            @Override
            public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value) {
                return null;
            }

            @Override
            public CompletionStage<byte[]> get(StorageTarget target, String objectKey) {
                return null;
            }

            @Override
            public void close() {
            }
        };
        ClaimCheckFilter brokenFilter = newFilter(resolver, brokenStore);

        RequestFilterResult produceResult = runProduce(brokenFilter,
                produceRequest(ORDERS_TOPIC, singleRecord(payload)));
        assertEquals(Errors.REQUEST_TIMED_OUT.code(), firstProduceErrorCode(produceResult));

        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, singleRecord(validEnv));
        runFetch(brokenFilter, fetch);
        FetchResponseData.PartitionData part = firstFetchedPartition(fetch);
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), part.errorCode());
        assertEquals(0, ((MemoryRecords) part.records()).sizeInBytes());
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void failedDownloadMapsToDocumentedFetchErrorCodeAndClearsOnlyAffectedPartition(ObjectStoreException.Reason reason) {
        byte[] payloadA = bytesOf('A', 200);
        byte[] payloadB = bytesOf('B', 200);
        byte[] envA = offloadAndGetEnvelope(ORDERS_TOPIC, payloadA);
        byte[] envB = offloadAndGetEnvelope(PAYMENTS_TOPIC, payloadB);

        store.failGetForBucket(ORDERS_BUCKET, reason);

        var fetch = new FetchResponseData();
        fetch.responses().add(topicFetch(ORDERS_TOPIC, Uuid.ZERO_UUID, 0, singleRecord(envA)));
        fetch.responses().add(topicFetch(PAYMENTS_TOPIC, Uuid.ZERO_UUID, 0, singleRecord(envB)));
        runFetch(filter, fetch);

        FetchResponseData.PartitionData failedPart = fetch.responses().get(0).partitions().getFirst();
        Errors expected = reason == ObjectStoreException.Reason.NOT_FOUND
                ? Errors.CORRUPT_MESSAGE
                : Errors.UNKNOWN_SERVER_ERROR;
        assertEquals(expected.code(), failedPart.errorCode());
        assertEquals(0, ((MemoryRecords) failedPart.records()).sizeInBytes());

        FetchResponseData.PartitionData okPart = fetch.responses().get(1).partitions().getFirst();
        assertEquals(Errors.NONE.code(), okPart.errorCode());
        assertArrayEquals(payloadB, toBytes(collectRecords((MemoryRecords) okPart.records()).getFirst().value()));
    }

    @Test
    void fetchRejectsMalformedEnvelopeWithCorruptMessage() {
        assertFetchError(ORDERS_TOPIC, new byte[] { 'K', 'R', 'C', '1', 0x09 }, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void fetchRejectsEnvelopeDeclaringSizeOverMaxValueBytesWithoutCallingStore() {
        byte[] digest = ClaimCheckSupport.sha256(bytesOf('D', 200));
        byte[] tooLargeDeclared = codec.encode(
                new ClaimCheckEnvelope(MAX_VALUE_BYTES + 1, digest, ORDERS_STORAGE_ID));
        int getsBefore = store.getCount();

        assertFetchError(ORDERS_TOPIC, tooLargeDeclared, Errors.CORRUPT_MESSAGE);
        assertEquals(getsBefore, store.getCount());
    }

    @Test
    void fetchRejectsUnknownStorageIdWithUnknownServerError() {
        byte[] digest = ClaimCheckSupport.sha256(bytesOf('D', 200));
        byte[] unknownIdEnv = codec.encode(new ClaimCheckEnvelope(200, digest, "unknown-store"));
        assertFetchError(ORDERS_TOPIC, unknownIdEnv, Errors.UNKNOWN_SERVER_ERROR);
    }

    @Test
    void fetchRejectsStorageIdForDifferentTopicWithCorruptMessage() {
        byte[] digest = ClaimCheckSupport.sha256(bytesOf('D', 200));
        byte[] wrongTopicEnv = codec.encode(new ClaimCheckEnvelope(200, digest, PAYMENTS_STORAGE_ID));
        assertFetchError(ORDERS_TOPIC, wrongTopicEnv, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void fetchRejectsDigestAndLengthMismatchesWithCorruptMessage() {
        byte[] payload = bytesOf('D', 200);
        byte[] validEnv = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        String key = objectKey(ORDERS_TOPIC, ClaimCheckSupport.sha256(payload));

        byte[] badDigestBytes = payload.clone();
        badDigestBytes[0] = 'X';
        store.corrupt(ORDERS_BUCKET, key, badDigestBytes);
        assertFetchError(ORDERS_TOPIC, validEnv, Errors.CORRUPT_MESSAGE);

        store.corrupt(ORDERS_BUCKET, key, Arrays.copyOf(payload, 50));
        assertFetchError(ORDERS_TOPIC, validEnv, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void resolvesFetchV13TopicIdsViaFilterContextAndFailsClosedOnLookupFailure() {
        byte[] payload = bytesOf('T', 200);
        byte[] env = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        Uuid topicId = Uuid.randomUuid();

        FetchResponseData fetchOk = fetchResponse("", topicId, 0, singleRecord(env));
        ResponseHeaderData header = new ResponseHeaderData().setCorrelationId(11);
        MockFilterContext okContext = MockFilterContext.builder(header, fetchOk)
                .withTopicName(topicId, ORDERS_TOPIC)
                .build();
        filter.onFetchResponse((short) 13, header, fetchOk, okContext).toCompletableFuture().join();

        FetchResponseData.PartitionData partOk = firstFetchedPartition(fetchOk);
        assertEquals(Errors.NONE.code(), partOk.errorCode());
        assertArrayEquals(payload, toBytes(collectRecords((MemoryRecords) partOk.records()).getFirst().value()));

        Uuid missingId = Uuid.randomUuid();
        FetchResponseData fetchFail = fetchResponse("", missingId, 0, singleRecord(env));
        MockFilterContext failContext = MockFilterContext.builder(header, fetchFail)
                .withTopicNameError(missingId, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID, "unknown"))
                .build();
        filter.onFetchResponse((short) 13, header, fetchFail, failContext).toCompletableFuture().join();

        FetchResponseData.PartitionData partFail = firstFetchedPartition(fetchFail);
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), partFail.errorCode());
        assertEquals(0, ((MemoryRecords) partFail.records()).sizeInBytes());
    }

    @Test
    void returnsIncompleteCompletionStageWithoutBlockingDuringAsyncUploadAndDownload() {
        store.delayPuts(true);
        store.delayGets(true);

        byte[] payload = bytesOf('W', 200);
        ProduceRequestData produce = produceRequest(ORDERS_TOPIC, singleRecord(payload));
        RequestHeaderData reqHeader = new RequestHeaderData().setCorrelationId(20);
        CompletionStage<RequestFilterResult> produceStage = filter.onProduceRequest(
                (short) 9, reqHeader, produce, MockFilterContext.builder(reqHeader, produce).build());

        assertFalse(produceStage.toCompletableFuture().isDone());
        assertEquals(1, store.pendingPutCount());

        assertTrue(store.completeNextPendingPut());
        assertFalse(produceStage.toCompletableFuture().join().shortCircuitResponse());

        FetchResponseData fetch = fetchResponse(ORDERS_TOPIC, firstProducedRecords(produce));
        ResponseHeaderData respHeader = new ResponseHeaderData().setCorrelationId(21);
        CompletionStage<ResponseFilterResult> fetchStage = filter.onFetchResponse(
                (short) 12, respHeader, fetch, MockFilterContext.builder(respHeader, fetch).build());

        assertFalse(fetchStage.toCompletableFuture().isDone());
        assertEquals(1, store.pendingGetCount());

        assertTrue(store.completeNextPendingGet());
        fetchStage.toCompletableFuture().join();

        MemoryRecords restored = (MemoryRecords) firstFetchedPartition(fetch).records();
        assertArrayEquals(payload, toBytes(collectRecords(restored).getFirst().value()));
    }

    private ClaimCheckFilter newFilter(StorageResolver customResolver, ObjectStore customStore) {
        return new ClaimCheckFilter(customResolver, customStore, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, null);
    }

    private void assertFetchError(String topic, byte[] rawValue, Errors expectedError) {
        FetchResponseData fetch = fetchResponse(topic, singleRecord(rawValue));
        runFetch(filter, fetch);
        FetchResponseData.PartitionData part = firstFetchedPartition(fetch);
        assertEquals(expectedError.code(), part.errorCode());
        assertEquals(0, ((MemoryRecords) part.records()).sizeInBytes());
    }

    private byte[] offloadAndGetEnvelope(String topic, byte[] payload) {
        ProduceRequestData produce = produceRequest(topic, singleRecord(payload));
        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        return toBytes(collectRecords(firstProducedRecords(produce)).getFirst().value());
    }

    private static RequestFilterResult runProduce(ClaimCheckFilter targetFilter, ProduceRequestData request) {
        RequestHeaderData header = new RequestHeaderData().setCorrelationId(1);
        return targetFilter.onProduceRequest(
                (short) 9, header, request, MockFilterContext.builder(header, request).build()
        ).toCompletableFuture().join();
    }

    private static ResponseFilterResult runFetch(ClaimCheckFilter targetFilter, FetchResponseData response) {
        ResponseHeaderData header = new ResponseHeaderData().setCorrelationId(2);
        return targetFilter.onFetchResponse(
                (short) 12, header, response, MockFilterContext.builder(header, response).build()
        ).toCompletableFuture().join();
    }

    private static FilterContext realResultContext(RequestHeaderData header, ProduceRequestData request) {
        MockFilterContext delegate = MockFilterContext.builder(header, request).build();
        return (FilterContext) Proxy.newProxyInstance(
                ClaimCheckFilterTest.class.getClassLoader(),
                new Class<?>[] { FilterContext.class },
                (proxy, method, args) -> "requestFilterResultBuilder".equals(method.getName())
                        ? new RequestFilterResultBuilderImpl()
                        : method.invoke(delegate, args)
        );
    }

    private static MemoryRecords firstProducedRecords(ProduceRequestData request) {
        return (MemoryRecords) request.topicData().iterator().next().partitionData().getFirst().records();
    }

    private static short firstProduceErrorCode(RequestFilterResult result) {
        assertTrue(result.shortCircuitResponse());
        ProduceResponseData response = assertInstanceOf(ProduceResponseData.class, result.message());
        return response.responses().iterator().next().partitionResponses().getFirst().errorCode();
    }

    private static FetchResponseData.PartitionData firstFetchedPartition(FetchResponseData response) {
        return response.responses().getFirst().partitions().getFirst();
    }

    private static void assertUnchangedTailRecords(
            List<Record> records,
            byte[] atThreshold,
            byte[] underThreshold,
            byte[] emptyValue
    ) {
        assertArrayEquals(atThreshold, toBytes(records.get(1).value()));
        assertArrayEquals(underThreshold, toBytes(records.get(2).value()));
        assertNull(records.get(3).value());
        assertArrayEquals(emptyValue, toBytes(records.get(4).value()));
    }

    private static void assertBatchMetadata(
            MemoryRecords records,
            CompressionType compression,
            long producerId,
            short producerEpoch,
            int baseSequence
    ) {
        RecordBatch batch = records.batches().iterator().next();
        assertEquals(compression, batch.compressionType());
        assertEquals(producerId, batch.producerId());
        assertEquals(producerEpoch, batch.producerEpoch());
        assertEquals(baseSequence, batch.baseSequence());
    }

    private static ProduceRequestData produceRequest(String topic, MemoryRecords records) {
        return produceRequest((short) -1, topic, 0, records);
    }

    private static ProduceRequestData produceRequest(short acks, String topic, int partition, MemoryRecords records) {
        var request = new ProduceRequestData().setAcks(acks).setTimeoutMs(5000);
        var topicData = new ProduceRequestData.TopicProduceData().setName(topic);
        topicData.partitionData().add(
                new ProduceRequestData.PartitionProduceData().setIndex(partition).setRecords(records));
        request.topicData().add(topicData);
        return request;
    }

    private static FetchResponseData fetchResponse(String topic, MemoryRecords records) {
        return fetchResponse(topic, Uuid.ZERO_UUID, 0, records);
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

    private static MemoryRecords singleRecord(byte[] value) {
        return records(new SimpleRecord(1L, null, value));
    }

    private static MemoryRecords records(SimpleRecord... records) {
        return buildRecords(CompressionType.NONE, -1L, (short) -1, -1, false, records);
    }

    private static MemoryRecords buildRecords(
            CompressionType compressionType,
            long producerId,
            short producerEpoch,
            int baseSequence,
            boolean transactional,
            SimpleRecord... records
    ) {
        var builder = new BatchAwareMemoryRecordsBuilder(new ByteBufferOutputStream(2048));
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

    private static MemoryRecords buildTransactionalMultiBatch(byte[] large, byte[] small) {
        var builder = new BatchAwareMemoryRecordsBuilder(new ByteBufferOutputStream(2048));
        builder.addBatch(RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, TimestampType.CREATE_TIME,
                0L, RecordBatch.NO_TIMESTAMP, 99L, (short) 1, 0, true, false, 0, RecordBatch.NO_TIMESTAMP);
        builder.appendWithOffset(0L, 100L, utf8("k0"), large, Record.EMPTY_HEADERS);
        builder.addBatch(RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, TimestampType.CREATE_TIME,
                1L, RecordBatch.NO_TIMESTAMP, 99L, (short) 1, 1, true, false, 0, RecordBatch.NO_TIMESTAMP);
        builder.appendWithOffset(1L, 101L, utf8("k1"), small, Record.EMPTY_HEADERS);

        MemoryRecords control = MemoryRecords.withEndTransactionMarker(
                2L, 102L, 0, 99L, (short) 1, new EndTransactionMarker(ControlRecordType.COMMIT, 0));
        for (var controlBatch : control.batches()) {
            builder.writeBatch(controlBatch);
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

    private static String objectKey(String topic, byte[] sha256) {
        return "claim-checks/" + topic + "/" + HexFormat.of().formatHex(sha256);
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] bytesOf(char ch, int length) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, (byte) ch);
        return bytes;
    }

    private static byte[] toBytes(ByteBuffer buf) {
        assertNotNull(buf);
        return ClaimCheckSupport.copyBytes(buf);
    }
}
