/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.lang.ref.WeakReference;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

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
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.metadata.TopicNameMappingException;
import io.kroxylicious.proxy.internal.filter.RequestFilterResultBuilderImpl;
import io.kroxylicious.testing.filter.context.MockFilterContext;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClaimCheckFilterTest {

    private static final long DEFAULT_THRESHOLD = 100L;
    private static final long MAX_VALUE_BYTES = 1024L;
    private static final FetchLimits DEFAULT_LIMITS = new FetchLimits(
            FetchLimits.DEFAULT_MAX_RESTORED_BYTES, FetchLimits.DEFAULT_MAX_RESTORED_RECORDS);
    private static final byte[] LARGE_VALUE = "M".repeat(200).getBytes(StandardCharsets.UTF_8);
    private static final int SMALLEST_REWRITE_BUFFER = 1024;
    private static final int PENDING_FETCH_RECORD_LIMIT = 20;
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
    private final TestClock clock = new TestClock();
    private final List<Timer> timers = new ArrayList<>();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final ClaimCheckMetrics metrics = new ClaimCheckMetrics(meters);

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
        var largeValue = bytesOf('A', 250);
        var atThreshold = bytesOf('B', 100);
        var underThreshold = bytesOf('C', 20);
        var emptyValue = new byte[0];
        Header[] headers = { new RecordHeader("trace-id", utf8("abc-123")) };

        var input = buildRecords(
                CompressionType.GZIP, 42L, (short) 3, 7, false,
                new SimpleRecord(1001L, utf8("k1"), largeValue, headers),
                new SimpleRecord(1002L, utf8("k2"), atThreshold, headers),
                new SimpleRecord(1003L, utf8("k3"), underThreshold),
                new SimpleRecord(1004L, utf8("k4"), (byte[]) null),
                new SimpleRecord(1005L, utf8("k5"), emptyValue)
        );

        var produce = produceRequest(ORDERS_TOPIC, input);
        var produceResult = runProduce(filter, produce);

        assertFalse(produceResult.shortCircuitResponse());
        assertFalse(produceResult.closeConnection());
        assertEquals(1, store.putCount());

        var forwarded = firstProducedRecords(produce);
        assertBatchMetadata(forwarded, CompressionType.GZIP, 42L, (short) 3, 7);

        var producedRecords = collectRecords(forwarded);
        assertEquals(5, producedRecords.size());

        var env = codec.decode(toBytes(producedRecords.get(0).value())).orElseThrow();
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

        var fetch = fetchResponse(ORDERS_TOPIC, forwarded);
        var fetchResult = runFetch(filter, fetch);
        assertFalse(fetchResult.closeConnection());

        var fetchedPart = firstFetchedPartition(fetch);
        assertEquals(Errors.NONE.code(), fetchedPart.errorCode());

        var restored = (MemoryRecords) fetchedPart.records();
        assertBatchMetadata(restored, CompressionType.GZIP, 42L, (short) 3, 7);

        var restoredRecords = collectRecords(restored);
        assertEquals(5, restoredRecords.size());
        assertArrayEquals(largeValue, toBytes(restoredRecords.get(0).value()));
        assertArrayEquals(utf8("k1"), toBytes(restoredRecords.get(0).key()));
        assertEquals(1001L, restoredRecords.get(0).timestamp());
        assertEquals("trace-id", restoredRecords.get(0).headers()[0].key());
        assertUnchangedTailRecords(restoredRecords, atThreshold, underThreshold, emptyValue);
    }

    @Test
    void respectsPerMappingThresholdWithoutAllowingItToRaiseMaxValueBytes() {
        var size60 = bytesOf('P', 60);
        var size50 = bytesOf('Q', 50);

        var produce = produceRequest(PAYMENTS_TOPIC,
                records(new SimpleRecord(1L, null, size60), new SimpleRecord(2L, null, size50)));
        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        assertEquals(1, store.putCount());

        var out = collectRecords(firstProducedRecords(produce));
        assertTrue(codec.decode(toBytes(out.get(0).value())).isPresent());
        assertArrayEquals(size50, toBytes(out.get(1).value()));

        try (var highThresholdResolver = createResolver(
                List.of(rawMapping("team-orders", "orders-high", List.of("orders.*"),
                        ORDERS_BUCKET, 5000L, "active")),
                ORDERS_OWNERSHIP)) {
            var strictFilter = newFilter(highThresholdResolver, store);
            var oversizeReq = produceRequest(ORDERS_TOPIC,
                    singleRecord(bytesOf('X', (int) MAX_VALUE_BYTES + 1)));

            var oversizeResult = runProduce(strictFilter, oversizeReq);
            assertEquals(Errors.MESSAGE_TOO_LARGE.code(), firstProduceErrorCode(oversizeResult));
            assertEquals(1, store.putCount());
        }
    }

    @Test
    void preservesControlBatchesAndMultiBatchMembershipOnProduceAndFetch() {
        var large = bytesOf('M', 200);
        var small = bytesOf('S', 10);

        var multiBatch = buildTransactionalMultiBatch(large, small);
        var produce = produceRequest(ORDERS_TOPIC, multiBatch);
        runProduce(filter, produce);

        var produced = firstProducedRecords(produce);
        var producedBatches = collectBatches(produced);
        assertEquals(3, producedBatches.size());
        assertFalse(producedBatches.get(0).isControlBatch());
        assertTrue(producedBatches.get(0).isTransactional());
        assertFalse(producedBatches.get(1).isControlBatch());
        assertTrue(producedBatches.get(2).isControlBatch());

        var fetch = fetchResponse(ORDERS_TOPIC, produced);
        runFetch(filter, fetch);

        var restoredBatches = collectBatches((MemoryRecords) firstFetchedPartition(fetch).records());
        assertEquals(3, restoredBatches.size());
        assertTrue(restoredBatches.get(2).isControlBatch());
        assertArrayEquals(large, toBytes(restoredBatches.get(0).iterator().next().value()));
        assertArrayEquals(small, toBytes(restoredBatches.get(1).iterator().next().value()));
    }

    @Test
    void passesThroughUnmappedTopicsUnchanged() {
        var large = bytesOf('U', 500);
        var produce = produceRequest(UNMAPPED_TOPIC, singleRecord(large));

        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        assertEquals(0, store.putCount());
        assertArrayEquals(large, toBytes(collectRecords(firstProducedRecords(produce)).getFirst().value()));
    }

    @Test
    void offloadsEveryValueThatStartsLikeAnEnvelopeWhateverItsSize() {
        var values = valuesThatStartLikeAnEnvelope();

        var produced = produceOrders(values);
        assertEachStoredAsReference(values, produced);

        var fetched = fetchOrders(produced);
        assertValues(values, fetched);
    }

    @Test
    void keepsAValueShorterThanTheMagicInTheRecord() {
        var values = List.of(utf8("KRC"));

        var produced = produceOrders(values);

        assertEquals(0, store.putCount());
        assertValues(values, produced);
    }

    @Test
    void conflictingActiveMappingsFailProduceWithRequestTimedOut() {
        try (var conflictResolver = createResolver(
                List.of(
                        rawMapping("team-orders", "orders-a", List.of("orders.large"), ORDERS_BUCKET, null, "active"),
                        rawMapping("team-orders", "orders-b", List.of("orders.*"), ORDERS_BUCKET, null, "active")
                ),
                ORDERS_OWNERSHIP)) {
            var conflictFilter = newFilter(conflictResolver, store);
            var produce = produceRequest(ORDERS_TOPIC, singleRecord(bytesOf('C', 200)));

            var result = runProduce(conflictFilter, produce);
            assertEquals(Errors.REQUEST_TIMED_OUT.code(), firstProduceErrorCode(result));
            assertEquals(0, store.putCount());
        }
    }

    @Test
    void readOnlyMappingIsIgnoredOnProduceAndRestoresOnFetch() {
        var payload = bytesOf('R', 200);
        var digest = ClaimCheckSupport.sha256(payload);
        var readOnlyMapping = StorageMapping.fromRaw(
                rawMapping("team-orders", "orders-legacy", List.of("orders.*"), ORDERS_BUCKET, null, "readOnly"));
        store.put(ClaimCheckSupport.toStorageTarget(readOnlyMapping, ORDERS_TOPIC),
                ClaimCheckSupport.deriveObjectKey(readOnlyMapping, ORDERS_TOPIC, digest), payload,
                Duration.ofSeconds(1))
                .toCompletableFuture().join();

        try (var readOnlyResolver = createResolver(
                List.of(rawMapping("team-orders", "orders-legacy", List.of("orders.*"),
                        ORDERS_BUCKET, null, "readOnly")),
                ORDERS_OWNERSHIP)) {
            var roFilter = newFilter(readOnlyResolver, store);

            var produce = produceRequest(ORDERS_TOPIC, singleRecord(payload));
            assertFalse(runProduce(roFilter, produce).shortCircuitResponse());
            assertEquals(1, store.putCount());

            var envelopeBytes = codec.encode(new ClaimCheckEnvelope(payload.length, digest, "orders-legacy"));
            var fetch = fetchResponse(ORDERS_TOPIC, singleRecord(envelopeBytes));
            runFetch(roFilter, fetch);

            var part = firstFetchedPartition(fetch);
            assertEquals(Errors.NONE.code(), part.errorCode());
            assertArrayEquals(payload, toBytes(collectRecords((MemoryRecords) part.records()).getFirst().value()));
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void failedUploadShortCircuitsProduceWithRequestTimedOut(ObjectStoreException.Reason reason) {
        store.failAllPuts(reason);
        var produce = produceRequest(ORDERS_TOPIC, singleRecord(bytesOf('F', 200)));

        var result = runProduce(filter, produce);
        assertFalse(result.closeConnection());
        assertEquals(Errors.REQUEST_TIMED_OUT.code(), firstProduceErrorCode(result));
    }

    @Test
    void failedProduceWithAcksZeroClosesConnectionWithoutResponse() {
        store.failAllPuts(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE);
        var produce = produceRequest((short) 0, ORDERS_TOPIC, 0, singleRecord(bytesOf('Z', 200)));
        var header = new RequestHeaderData().setCorrelationId(44);

        var result = filter.onProduceRequest(
                (short) 9, header, produce, realResultContext(header, produce)).toCompletableFuture().join();

        assertTrue(result.closeConnection());
        assertFalse(result.shortCircuitResponse());
        assertNull(result.message());
    }

    @Test
    void produceValueExceedingMaxValueBytesReturnsMessageTooLarge() {
        var produce = produceRequest(ORDERS_TOPIC,
                singleRecord(bytesOf('L', (int) MAX_VALUE_BYTES + 1)));

        var result = runProduce(filter, produce);
        assertEquals(Errors.MESSAGE_TOO_LARGE.code(), firstProduceErrorCode(result));
        assertEquals(0, store.putCount());
    }

    @Test
    void nullStageFromBrokenObjectStoreFailsClosedOnProduceAndFetch() {
        var payload = bytesOf('N', 200);
        var validEnv = offloadAndGetEnvelope(ORDERS_TOPIC, payload);

        var brokenStore = new ObjectStore() {
            @Override
            public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value, Duration timeout) {
                return null;
            }

            @Override
            public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes, Duration timeout) {
                return null;
            }

            @Override
            public void close() {
            }
        };
        var brokenFilter = newFilter(resolver, brokenStore);

        var produceResult = runProduce(brokenFilter, produceRequest(ORDERS_TOPIC, singleRecord(payload)));
        assertEquals(Errors.REQUEST_TIMED_OUT.code(), firstProduceErrorCode(produceResult));

        var fetch = fetchResponse(ORDERS_TOPIC, singleRecord(validEnv));
        runFetch(brokenFilter, fetch);
        var part = firstFetchedPartition(fetch);
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), part.errorCode());
        assertEquals(0, ((MemoryRecords) part.records()).sizeInBytes());
    }

    @ParameterizedTest
    @EnumSource(ObjectStoreException.Reason.class)
    void failedDownloadMapsToDocumentedFetchErrorCodeAndClearsOnlyAffectedPartition(ObjectStoreException.Reason reason) {
        var payloadA = bytesOf('A', 200);
        var payloadB = bytesOf('B', 200);
        var envA = offloadAndGetEnvelope(ORDERS_TOPIC, payloadA);
        var envB = offloadAndGetEnvelope(PAYMENTS_TOPIC, payloadB);

        store.failGetForBucket(ORDERS_BUCKET, reason);

        var fetch = new FetchResponseData();
        fetch.responses().add(topicFetch(ORDERS_TOPIC, Uuid.ZERO_UUID, 0, singleRecord(envA)));
        fetch.responses().add(topicFetch(PAYMENTS_TOPIC, Uuid.ZERO_UUID, 0, singleRecord(envB)));
        runFetch(filter, fetch);

        var failedPart = fetch.responses().get(0).partitions().getFirst();
        var expected = reason == ObjectStoreException.Reason.NOT_FOUND
                ? Errors.CORRUPT_MESSAGE
                : Errors.UNKNOWN_SERVER_ERROR;
        assertEquals(expected.code(), failedPart.errorCode());
        assertEquals(0, ((MemoryRecords) failedPart.records()).sizeInBytes());

        var okPart = fetch.responses().get(1).partitions().getFirst();
        assertEquals(Errors.NONE.code(), okPart.errorCode());
        assertArrayEquals(payloadB, toBytes(collectRecords((MemoryRecords) okPart.records()).getFirst().value()));
    }

    @Test
    void fetchRejectsMalformedEnvelopeWithCorruptMessage() {
        assertFetchError(ORDERS_TOPIC, new byte[] { 'K', 'R', 'C', '1', 0x09 }, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void fetchRejectsEnvelopeDeclaringSizeOverMaxValueBytesWithoutCallingStore() {
        var digest = ClaimCheckSupport.sha256(bytesOf('D', 200));
        var tooLargeDeclared = codec.encode(
                new ClaimCheckEnvelope(MAX_VALUE_BYTES + 1, digest, ORDERS_STORAGE_ID));
        int getsBefore = store.getCount();

        assertFetchError(ORDERS_TOPIC, tooLargeDeclared, Errors.CORRUPT_MESSAGE);
        assertEquals(getsBefore, store.getCount());
    }

    @Test
    void fetchRejectsUnknownStorageIdWithUnknownServerError() {
        var digest = ClaimCheckSupport.sha256(bytesOf('D', 200));
        var unknownIdEnv = codec.encode(new ClaimCheckEnvelope(200, digest, "unknown-store"));
        assertFetchError(ORDERS_TOPIC, unknownIdEnv, Errors.UNKNOWN_SERVER_ERROR);
    }

    @Test
    void fetchRejectsStorageIdForDifferentTopicWithCorruptMessage() {
        var digest = ClaimCheckSupport.sha256(bytesOf('D', 200));
        var wrongTopicEnv = codec.encode(new ClaimCheckEnvelope(200, digest, PAYMENTS_STORAGE_ID));
        assertFetchError(ORDERS_TOPIC, wrongTopicEnv, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void fetchRejectsDigestAndLengthMismatchesWithCorruptMessage() {
        var payload = bytesOf('D', 200);
        var validEnv = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        var key = objectKey(ORDERS_TOPIC, ClaimCheckSupport.sha256(payload));

        var badDigestBytes = payload.clone();
        badDigestBytes[0] = 'X';
        store.corrupt(ORDERS_BUCKET, key, badDigestBytes);
        assertFetchError(ORDERS_TOPIC, validEnv, Errors.CORRUPT_MESSAGE);

        store.corrupt(ORDERS_BUCKET, key, Arrays.copyOf(payload, 50));
        assertFetchError(ORDERS_TOPIC, validEnv, Errors.CORRUPT_MESSAGE);
    }

    @Test
    void fetchRejectsAnObjectLargerThanTheEnvelopeClaimsWithoutReturningIt() {
        var payload = bytesOf('L', 200);
        var validEnv = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        var key = objectKey(ORDERS_TOPIC, ClaimCheckSupport.sha256(payload));
        var staleOrTamperedObject = bytesOf('L', 64 * 1024);

        store.corrupt(ORDERS_BUCKET, key, staleOrTamperedObject);

        assertFetchError(ORDERS_TOPIC, validEnv, Errors.UNKNOWN_SERVER_ERROR);
    }

    @Test
    void resolvesFetchV13TopicIdsViaFilterContextAndFailsClosedOnLookupFailure() {
        var payload = bytesOf('T', 200);
        var env = offloadAndGetEnvelope(ORDERS_TOPIC, payload);
        var topicId = Uuid.randomUuid();

        var fetchOk = fetchResponse("", topicId, 0, singleRecord(env));
        var header = new ResponseHeaderData().setCorrelationId(11);
        var okContext = MockFilterContext.builder(header, fetchOk)
                .withTopicName(topicId, ORDERS_TOPIC)
                .build();
        filter.onFetchResponse((short) 13, header, fetchOk, okContext).toCompletableFuture().join();

        var partOk = firstFetchedPartition(fetchOk);
        assertEquals(Errors.NONE.code(), partOk.errorCode());
        assertArrayEquals(payload, toBytes(collectRecords((MemoryRecords) partOk.records()).getFirst().value()));

        var missingId = Uuid.randomUuid();
        var fetchFail = fetchResponse("", missingId, 0, singleRecord(env));
        var failContext = MockFilterContext.builder(header, fetchFail)
                .withTopicNameError(missingId, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID, "unknown"))
                .build();
        filter.onFetchResponse((short) 13, header, fetchFail, failContext).toCompletableFuture().join();

        var partFail = firstFetchedPartition(fetchFail);
        assertEquals(Errors.UNKNOWN_SERVER_ERROR.code(), partFail.errorCode());
        assertEquals(0, ((MemoryRecords) partFail.records()).sizeInBytes());
    }

    @Test
    void returnsIncompleteCompletionStageWithoutBlockingDuringAsyncUploadAndDownload() {
        store.delayPuts(true);
        store.delayGets(true);

        var payload = bytesOf('W', 200);
        var produce = produceRequest(ORDERS_TOPIC, singleRecord(payload));
        var reqHeader = new RequestHeaderData().setCorrelationId(20);
        var produceStage = filter.onProduceRequest(
                (short) 9, reqHeader, produce, MockFilterContext.builder(reqHeader, produce).build());

        assertFalse(produceStage.toCompletableFuture().isDone());
        assertEquals(1, store.pendingPutCount());

        assertTrue(store.completeNextPendingPut());
        assertFalse(produceStage.toCompletableFuture().join().shortCircuitResponse());

        var fetch = fetchResponse(ORDERS_TOPIC, firstProducedRecords(produce));
        var respHeader = new ResponseHeaderData().setCorrelationId(21);
        var fetchStage = filter.onFetchResponse(
                (short) 12, respHeader, fetch, MockFilterContext.builder(respHeader, fetch).build());

        assertFalse(fetchStage.toCompletableFuture().isDone());
        assertEquals(1, store.pendingGetCount());

        assertTrue(store.completeNextPendingGet());
        fetchStage.toCompletableFuture().join();

        var restored = (MemoryRecords) firstFetchedPartition(fetch).records();
        assertArrayEquals(payload, toBytes(collectRecords(restored).getFirst().value()));
    }

    @Test
    void oneFetchResponseRestoresNoMoreThanFiveHundredRecordsByDefault() {
        var fetch = fetchResponse(ORDERS_TOPIC, oneRecordBatches(0L, 501, storedEnvelope()));

        runFetch(filter, fetch);

        assertEquals(500, store.getCount());
        assertEquals(500, offsets(firstFetchedPartition(fetch)).size());
    }

    @ParameterizedTest(name = "limits of {0} bytes and {1} records restore {2} of 3 batches")
    @CsvSource({
            "600, 3, 3",
            "599, 500, 2",
            "600, 2, 2"
    })
    void cutsAPartitionBeforeTheFirstBatchThatDoesNotFitWithinTheLimits(long maxBytes, int maxRecords, int restored) {
        var fetch = fetchResponse(ORDERS_TOPIC, oneRecordBatches(0L, 3, storedEnvelope()));

        runFetch(filterLimitedTo(maxBytes, maxRecords), fetch);

        var part = firstFetchedPartition(fetch);
        assertServed(part, LongStream.range(0, restored).boxed().toList());
        assertEveryValueRestored(part);
        assertEquals(restored, store.getCount());
    }

    @ParameterizedTest
    @ValueSource(bytes = { RecordBatch.MAGIC_VALUE_V0, RecordBatch.MAGIC_VALUE_V1 })
    void cutsBetweenCompressedBatchesOfALegacyFormat(byte magic) {
        var envelope = storedEnvelope();
        var fetch = fetchResponse(ORDERS_TOPIC, legacyBatches(magic, batch(envelope, envelope), batch(envelope)));

        runFetch(filterLimitedTo(1024L, 2), fetch);

        var part = firstFetchedPartition(fetch);
        assertServed(part, List.of(0L, 1L));
        assertEveryValueRestored(part);
        assertEquals(2, store.getCount());
    }

    @Test
    void scansALargeCompressedLegacyBatchWithoutDecompressingItForEveryRecord() {
        var values = new byte[20_000][];
        Arrays.fill(values, bytesOf('S', 10));
        var fetch = fetchResponse(ORDERS_TOPIC, legacyBatches(RecordBatch.MAGIC_VALUE_V1, values));

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> runFetch(filter, fetch));
    }

    @Test
    void restoresAWholeFirstBatchThatAloneExceedsBothLimits() {
        var envelope = storedEnvelope();
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope, envelope, envelope), batch(envelope)));

        runFetch(filterLimitedTo(1L, 1), fetch);

        assertServed(firstFetchedPartition(fetch), List.of(0L, 1L, 2L));
        assertEquals(3, store.getCount());
    }

    @Test
    void keepsCompressionAndOffsetsOfTheBatchesBeforeTheCut() {
        var envelope = storedEnvelope();
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.GZIP, batch(envelope, envelope), batch(envelope)));

        runFetch(filterLimitedTo(1024L, 2), fetch);

        var part = firstFetchedPartition(fetch);
        assertServed(part, List.of(0L, 1L));
        assertOneBatchCompressedWith(CompressionType.GZIP, part);
        assertEveryValueRestored(part);
    }

    @Test
    void keepsRecordsWithoutEnvelopesThatComeBeforeTheCut() {
        var envelope = storedEnvelope();
        var small = bytesOf('S', 10);
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope), batch(small), batch(envelope), batch(small)));

        runFetch(filterLimitedTo(1024L, 1), fetch);

        assertServed(firstFetchedPartition(fetch), List.of(0L, 1L));
    }

    @Test
    void returnsTheBatchesBeforeItsFirstEnvelopeForAPartitionThatGetsNoneOfTheAllowance() {
        var envelope = storedEnvelope();
        var ordinary = bytesOf('S', 10);
        var records = recordBatches(
                CompressionType.NONE, batch(ordinary), batch(ordinary, ordinary), batch(envelope), batch(ordinary));
        var ordinaryBatches = collectBatches(records).subList(0, 2);
        var fetch = fetchResponse(ORDERS_TOPIC, singleRecord(envelope));
        addPartition(fetch, records);

        runFetch(filterLimitedTo(1024L, 1), fetch);

        var cut = firstPartitionOfTopic(fetch, 1);
        assertServed(cut, List.of(0L, 1L, 2L));
        assertEquals(ordinaryBatches, collectBatches((MemoryRecords) cut.records()));
        assertEquals(1, store.getCount());
    }

    @Test
    void cutsAControlBatchThatFollowsTheCut() {
        var envelope = storedEnvelope();
        var cut = fetchResponse(ORDERS_TOPIC, buildTransactionalMultiBatch(envelope, envelope));
        var whole = fetchResponse(ORDERS_TOPIC, buildTransactionalMultiBatch(envelope, envelope));

        runFetch(filterLimitedTo(1024L, 1), cut);
        runFetch(filterLimitedTo(1024L, 2), whole);

        assertServed(firstFetchedPartition(cut), List.of(0L));
        assertEndsWithAControlBatch(3, firstFetchedPartition(whole));
    }

    @ParameterizedTest(name = "{0} envelopes in batches of {1}")
    @CsvSource({ "20, 1", "2000, 1", "20, 10", "2000, 10" })
    void aPendingResponseKeepsNoReferencesToTheEnvelopesBeyondTheCut(int envelopes, int envelopesPerBatch) {
        var tracking = trackTheDecodedEnvelopes();

        var pending = fetchWithDownloadsPending(
                tracking, fetchResponse(ORDERS_TOPIC, batchesOf(envelopes, envelopesPerBatch, storedEnvelope())));

        assertEquals(PENDING_FETCH_RECORD_LIMIT, tracking.envelopesStillReferenced());
        assertFalse(pending.toCompletableFuture().isDone());
    }

    @Test
    void aPartitionThatFailsResolutionKeepsNoReferencesWhileTheOthersDownload() {
        var unknownStorage = unrestorableEnvelope(Unrestorable.UNKNOWN_STORAGE_ID, LARGE_VALUE);
        var fetch = fetchResponse(ORDERS_TOPIC, batchesOf(20, 1, unknownStorage));
        addPartition(fetch, batchesOf(20, 1, storedEnvelope()));
        var tracking = trackTheDecodedEnvelopes();

        var pending = fetchWithDownloadsPending(tracking, fetch);

        assertEquals(PENDING_FETCH_RECORD_LIMIT, tracking.envelopesStillReferenced());
        assertFalse(pending.toCompletableFuture().isDone());
    }

    @ParameterizedTest(name = "{0} envelopes in the partition")
    @ValueSource(ints = { 100, 2000 })
    void readsNoFurtherInAPartitionThanTheFirstBatchThatCannotFit(int envelopes) {
        var tracking = trackTheDecodedEnvelopes();

        fetchWithDownloadsPending(
                tracking, fetchResponse(ORDERS_TOPIC, batchesOf(envelopes, 1, storedEnvelope())));

        var scannedToTheCut = PENDING_FETCH_RECORD_LIMIT + 1;
        var decodedAgainForDownload = PENDING_FETCH_RECORD_LIMIT;
        assertEquals(scannedToTheCut + decodedAgainForDownload, tracking.decodedEnvelopes());
    }

    @Test
    void sharesTheLimitsBetweenPartitionsAndServesAPassedOverPartitionFirstNextTime() {
        var envelope = storedEnvelope();
        var limited = filterLimitedTo(1024L, 1);

        var first = fetchTwoPartitions(limited, envelope);
        var second = fetchTwoPartitions(limited, envelope);
        var third = fetchTwoPartitions(limited, envelope);

        assertEquals(List.of(1, 0), restoredPerPartition(first));
        assertEquals(Errors.NONE.code(), first.responses().getFirst().partitions().get(1).errorCode());
        assertEquals(List.of(0, 1), restoredPerPartition(second));
        assertEquals(List.of(1, 0), restoredPerPartition(third));
    }

    @Test
    void aPartitionThatFailsResolutionUsesNoneOfTheAllowance() {
        var unknownStorage = unrestorableEnvelope(Unrestorable.UNKNOWN_STORAGE_ID, LARGE_VALUE);
        var fetch = fetchResponse(ORDERS_TOPIC, singleRecord(unknownStorage));
        addPartition(fetch, oneRecordBatches(0L, 2, storedEnvelope()));

        runFetch(filterLimitedTo(1024L, 1), fetch);

        assertFailed(firstPartitionOfTopic(fetch, 0), Errors.UNKNOWN_SERVER_ERROR);
        assertServed(firstPartitionOfTopic(fetch, 1), List.of(0L));
        assertEveryValueRestored(firstPartitionOfTopic(fetch, 1));
    }

    @ParameterizedTest(name = "intervening response has envelopes: {0}")
    @ValueSource(booleans = { true, false })
    void partitionsNoLongerFetchedDoNotKeepTheirTurnsWithoutLimit(boolean interveningResponseHasEnvelopes) {
        var envelope = storedEnvelope();
        var limited = filterLimitedTo(1024L, 1);
        leaveMorePartitionsWaitingThanAreRemembered(limited, envelope);
        runFetch(limited, interveningResponseHasEnvelopes
                ? fetchOfPartitions(envelope, 5000)
                : new FetchResponseData());

        var afterChurn = fetchOfPartitions(envelope, 6000, 1001);
        runFetch(limited, afterChurn);

        assertEquals(List.of(1, 0), restoredPerPartition(afterChurn));
    }

    @Test
    void aPartitionLeftOutOfAResponseKeepsItsTurn() {
        var envelope = storedEnvelope();
        var limited = filterLimitedTo(1024L, 1);
        runFetch(limited, fetchOfPartitions(envelope, 0, 1));
        runFetch(limited, fetchOfPartitions(envelope, 2));

        var returned = fetchOfPartitions(envelope, 3, 1);
        runFetch(limited, returned);

        assertEquals(List.of(0, 1), restoredPerPartition(returned));
    }

    @ParameterizedTest
    @EnumSource(Unrestorable.class)
    void returnsTheBatchesBeforeAnUnrestorableEnvelopeThatIsBeyondTheLimits(Unrestorable unrestorable) {
        var envelope = storedEnvelope();
        var broken = unrestorableEnvelope(unrestorable, LARGE_VALUE);
        var limited = filterLimitedTo(1024L, 2);
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope), batch(envelope), batch(broken)));
        var fromTheBrokenBatch = fetchResponse(ORDERS_TOPIC, oneRecordBatches(2L, 1, broken));

        runFetch(limited, fetch);
        runFetch(limited, fromTheBrokenBatch);

        assertServed(firstFetchedPartition(fetch), List.of(0L, 1L));
        assertFailed(firstFetchedPartition(fromTheBrokenBatch), unrestorable.error);
    }

    @ParameterizedTest
    @EnumSource(Unrestorable.class)
    void aPartitionWithAnUnrestorableEnvelopeWithinTheLimitsFailsAndUsesNoneOfTheAllowance(
            Unrestorable unrestorable) {
        var envelope = storedEnvelope();
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope), batch(unrestorableEnvelope(unrestorable, LARGE_VALUE))));
        addPartition(fetch, oneRecordBatches(0L, 3, envelope));

        runFetch(filterLimitedTo(4096L, 2), fetch);

        assertFailed(firstPartitionOfTopic(fetch, 0), unrestorable.error);
        assertServed(firstPartitionOfTopic(fetch, 1), List.of(0L, 1L));
    }

    private enum Unrestorable {
        MALFORMED(Errors.CORRUPT_MESSAGE),
        LARGER_THAN_MAX_VALUE_BYTES(Errors.CORRUPT_MESSAGE),
        UNKNOWN_STORAGE_ID(Errors.UNKNOWN_SERVER_ERROR),
        STORAGE_ID_OF_ANOTHER_TOPIC(Errors.CORRUPT_MESSAGE);

        private final Errors error;

        Unrestorable(Errors error) {
            this.error = error;
        }
    }

    private byte[] unrestorableEnvelope(Unrestorable unrestorable, byte[] payload) {
        var digest = ClaimCheckSupport.sha256(payload);
        return switch (unrestorable) {
            case MALFORMED -> new byte[] { 'K', 'R', 'C', '1', 0x09 };
            case LARGER_THAN_MAX_VALUE_BYTES ->
                    codec.encode(new ClaimCheckEnvelope(MAX_VALUE_BYTES + 1, digest, ORDERS_STORAGE_ID));
            case UNKNOWN_STORAGE_ID -> codec.encode(new ClaimCheckEnvelope(200, digest, "unknown-store"));
            case STORAGE_ID_OF_ANOTHER_TOPIC ->
                    codec.encode(new ClaimCheckEnvelope(200, digest, PAYMENTS_STORAGE_ID));
        };
    }

    @Test
    void cutsBeforeABatchWhoseEnvelopesExceedTheRecordLimitEvenWhenOneOfThemIsMalformed() {
        var envelope = storedEnvelope();
        var malformed = unrestorableEnvelope(Unrestorable.MALFORMED, LARGE_VALUE);
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope), batch(malformed, envelope)));

        runFetch(filterLimitedTo(1024L, 2), fetch);

        assertServed(firstFetchedPartition(fetch), List.of(0L));
    }

    @ParameterizedTest
    @ValueSource(longs = { MAX_VALUE_BYTES + 1, Long.MAX_VALUE })
    void cutsBeforeABatchWhoseDeclaredSizesExceedTheByteLimitEvenWhenTheyExceedMaxValueBytes(long declaredSize) {
        var envelope = storedEnvelope();
        var oversized = envelopeDeclaring(declaredSize);
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope), batch(oversized, oversized)));

        runFetch(filterLimitedTo(300L, 500), fetch);

        assertServed(firstFetchedPartition(fetch), List.of(0L));
    }

    @Test
    void aFailedTopicIdLookupFailsItsPartitionOnlyOnceItsBatchIsWithinTheLimits() {
        var envelope = storedEnvelope();
        var limited = filterLimitedTo(1024L, 1);
        var knownId = Uuid.randomUuid();
        var unknownId = Uuid.randomUuid();
        var both = fetchResponse("", knownId, 0, singleRecord(envelope));
        both.responses().add(topicFetch("", unknownId, 0, singleRecord(envelope)));
        var next = fetchResponse("", unknownId, 0, singleRecord(envelope));

        runFetchByTopicId(limited, both, knownId, unknownId);
        runFetchByTopicId(limited, next, knownId, unknownId);

        assertServed(firstPartitionOfTopic(both, 1), List.of());
        assertFailed(firstFetchedPartition(next), Errors.UNKNOWN_SERVER_ERROR);
    }

    @Test
    void anAdmittedMalformedEnvelopeIsReportedAheadOfAFailedTopicIdLookup() {
        var malformed = unrestorableEnvelope(Unrestorable.MALFORMED, LARGE_VALUE);
        var unknownId = Uuid.randomUuid();
        var fetch = fetchResponse("", unknownId, 0, singleRecord(malformed));

        runFetchByTopicId(filter, fetch, Uuid.randomUuid(), unknownId);

        assertFailed(firstFetchedPartition(fetch), Errors.CORRUPT_MESSAGE);
    }

    @Test
    void anAdmittedMalformedEnvelopeIsReportedAheadOfAnEarlierUnknownStorageId() {
        var fetch = fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE,
                batch(unrestorableEnvelope(Unrestorable.UNKNOWN_STORAGE_ID, LARGE_VALUE)),
                batch(unrestorableEnvelope(Unrestorable.MALFORMED, LARGE_VALUE))));

        runFetch(filter, fetch);

        assertFailed(firstFetchedPartition(fetch), Errors.CORRUPT_MESSAGE);
    }

    @ParameterizedTest(name = "{0}, after a restorable batch: {1}")
    @CsvSource({
            "MALFORMED, false",
            "MALFORMED, true",
            "LARGER_THAN_MAX_VALUE_BYTES, false",
            "LARGER_THAN_MAX_VALUE_BYTES, true"
    })
    void failsAPartitionThatCanOnlyFailWithoutAskingForItsTopicName(
            Unrestorable unrestorable, boolean afterARestorableBatch) {
        var broken = unrestorableEnvelope(unrestorable, LARGE_VALUE);
        var records = afterARestorableBatch
                ? recordBatches(CompressionType.NONE, batch(storedEnvelope()), batch(broken))
                : singleRecord(broken);
        var fetch = fetchResponse("", Uuid.randomUuid(), 0, records);

        var pending = fetchWhileTopicNamesNeverArrive(filter, fetch);

        assertEquals(Set.of(), pending.askedFor());
        assertTrue(pending.result().toCompletableFuture().isDone());
        assertFailed(firstFetchedPartition(fetch), unrestorable.error);
    }

    @Test
    void asksOnlyForTheNamesOfPartitionsThatMayDownload() {
        var brokenTopicId = Uuid.randomUuid();
        var downloadableTopicId = Uuid.randomUuid();
        var broken = unrestorableEnvelope(Unrestorable.MALFORMED, LARGE_VALUE);
        var fetch = fetchResponse("", brokenTopicId, 0, singleRecord(broken));
        fetch.responses().add(topicFetch("", downloadableTopicId, 0, singleRecord(storedEnvelope())));

        var pending = fetchWhileTopicNamesNeverArrive(filter, fetch);

        assertEquals(Set.of(downloadableTopicId), pending.askedFor());
    }

    @Test
    void asksForTheTopicNameWhenTheUnrestorableEnvelopeIsBeyondTheLimits() {
        var topicId = Uuid.randomUuid();
        var broken = unrestorableEnvelope(Unrestorable.MALFORMED, LARGE_VALUE);
        var fetch = fetchResponse("", topicId, 0, recordBatches(
                CompressionType.NONE, batch(storedEnvelope()), batch(broken)));

        var pending = fetchWhileTopicNamesNeverArrive(filterLimitedTo(1024L, 1), fetch);

        assertEquals(Set.of(topicId), pending.askedFor());
    }

    @Test
    void leavesOutTheNameOfAPartitionThatFailsWithinWhatIsLeftForIt() {
        var failingTopicId = Uuid.randomUuid();
        var healthyTopicId = Uuid.randomUuid();
        var fetch = fetchResponse("", failingTopicId, 0, restorableThenMalformedBatch());
        fetch.responses().add(topicFetch("", healthyTopicId, 0, singleRecord(storedEnvelope())));

        var pending = fetchWhileTopicNamesNeverArrive(filterLimitedTo(1024L, 2), fetch);

        assertEquals(Set.of(healthyTopicId), pending.askedFor());
    }

    @Test
    void asksForTheNameWhenAnEarlierPartitionPutsTheMalformedEnvelopeBeyondTheLimits() {
        var earlierTopicId = Uuid.randomUuid();
        var laterTopicId = Uuid.randomUuid();
        var fetch = fetchResponse("", earlierTopicId, 0, singleRecord(storedEnvelope()));
        fetch.responses().add(topicFetch("", laterTopicId, 0, restorableThenMalformedBatch()));

        var pending = fetchWhileTopicNamesNeverArrive(filterLimitedTo(1024L, 2), fetch);

        assertEquals(Set.of(earlierTopicId, laterTopicId), pending.askedFor());
    }

    @Test
    void leavesOutTheNameOfAPartitionWhenTheEarlierOneCanOnlyEverTakeItsFirstBatch() {
        var envelope = storedEnvelope();
        var earlierTopicId = Uuid.randomUuid();
        var laterTopicId = Uuid.randomUuid();
        var fetch = fetchResponse("", earlierTopicId, 0, recordBatches(
                CompressionType.NONE, batch(envelope, envelope), batch(envelope, envelope, envelope, envelope)));
        fetch.responses().add(topicFetch("", laterTopicId, 0, restorableThenMalformedBatch()));

        var pending = fetchWhileTopicNamesNeverArrive(filterLimitedTo(4096L, 5), fetch);

        assertEquals(Set.of(earlierTopicId), pending.askedFor());
    }

    @Test
    void neverLooksUpAPartitionThatCannotDownloadWhateverHappensToTheEarlierOne() {
        var envelope = storedEnvelope();
        var earlierTopicId = Uuid.randomUuid();
        var laterTopicId = Uuid.randomUuid();
        var fetch = fetchResponse("", earlierTopicId, 0, recordBatches(
                CompressionType.NONE, batch(envelope, envelope)));
        fetch.responses().add(topicFetch("", laterTopicId, 0, restorableThenMalformedBatch()));

        var lookups = fetchAnsweringTopicNames(filterLimitedTo(1024L, 2), fetch, Set.of(earlierTopicId));

        assertEquals(List.of(Set.of(earlierTopicId)), lookups);
        assertFailed(firstPartitionOfTopic(fetch, 1), Errors.CORRUPT_MESSAGE);
    }

    @ParameterizedTest
    @EnumSource(EarlierFailure.class)
    void servesAPartitionThatAnEarlierFailureLetsInFromTheNextResponse(EarlierFailure failure) {
        var envelope = storedEnvelope();
        var earlierTopicId = Uuid.randomUuid();
        var laterTopicId = Uuid.randomUuid();
        var earlierValue = failure == EarlierFailure.UNKNOWN_STORAGE_ID
                ? unrestorableEnvelope(Unrestorable.UNKNOWN_STORAGE_ID, LARGE_VALUE)
                : envelope;
        var unresolvable = failure == EarlierFailure.FAILED_LOOKUP
                ? Set.of(earlierTopicId)
                : Set.<Uuid>of();
        var limited = filterLimitedTo(1024L, 1);
        var first = fetchOfTwoTopics(
                earlierTopicId, singleRecord(earlierValue), laterTopicId, singleRecord(envelope));
        var second = fetchOfTwoTopics(
                earlierTopicId, singleRecord(earlierValue), laterTopicId, singleRecord(envelope));

        var firstLookups = fetchAnsweringTopicNames(limited, first, unresolvable);
        var secondLookups = fetchAnsweringTopicNames(limited, second, unresolvable);

        assertEquals(List.of(Set.of(earlierTopicId)), firstLookups);
        assertFailed(firstPartitionOfTopic(first, 0), Errors.UNKNOWN_SERVER_ERROR);
        assertServed(firstPartitionOfTopic(first, 1), List.of());
        assertEquals(List.of(Set.of(laterTopicId)), secondLookups);
        assertServed(firstPartitionOfTopic(second, 1), List.of(0L));
        assertEveryValueRestored(firstPartitionOfTopic(second, 1));
    }

    @Test
    void passesOverAPartitionThatAnEarlierFailureMovesBeforeItsMalformedEnvelope() {
        var envelope = storedEnvelope();
        var firstTopicId = Uuid.randomUuid();
        var secondTopicId = Uuid.randomUuid();
        var thirdTopicId = Uuid.randomUuid();
        var fetch = fetchResponse("", firstTopicId, 0, recordBatches(
                CompressionType.NONE, batch(envelope, envelope)));
        fetch.responses().add(topicFetch("", secondTopicId, 0, recordBatches(
                CompressionType.NONE, batch(envelope), batch(envelope, envelope, envelope))));
        fetch.responses().add(topicFetch("", thirdTopicId, 0, restorableThenMalformedBatch()));

        var lookups = fetchAnsweringTopicNames(filterLimitedTo(4096L, 5), fetch, Set.of(firstTopicId));

        assertEquals(List.of(Set.of(firstTopicId, secondTopicId)), lookups);
        assertServed(firstPartitionOfTopic(fetch, 2), List.of());
    }

    private enum EarlierFailure {
        FAILED_LOOKUP,
        UNKNOWN_STORAGE_ID
    }

    private MemoryRecords restorableThenMalformedBatch() {
        return recordBatches(
                CompressionType.NONE,
                batch(storedEnvelope()),
                batch(unrestorableEnvelope(Unrestorable.MALFORMED, LARGE_VALUE)));
    }

    @Test
    void looksUpTopicNamesOnceHoweverManyTopicsAFailureCouldLetIn() {
        var unknownStorage = unrestorableEnvelope(Unrestorable.UNKNOWN_STORAGE_ID, LARGE_VALUE);
        var fetch = fetchOfTopicIds(20_000, unknownStorage);

        var lookups = fetchAnsweringTopicNames(filterLimitedTo(1024L, 1), fetch, Set.of());

        assertEquals(1, lookups.size());
        assertFailed(firstPartitionOfTopic(fetch, 0), Errors.UNKNOWN_SERVER_ERROR);
        assertServed(firstPartitionOfTopic(fetch, 19_999), List.of());
    }

    private static FetchResponseData fetchOfTopicIds(int topics, byte[] value) {
        var response = new FetchResponseData();
        for (int i = 0; i < topics; i++) {
            response.responses().add(topicFetch("", Uuid.randomUuid(), 0, singleRecord(value)));
        }
        return response;
    }

    private static FetchResponseData fetchOfTwoTopics(
            Uuid firstTopicId, MemoryRecords firstRecords, Uuid secondTopicId, MemoryRecords secondRecords) {
        var response = fetchResponse("", firstTopicId, 0, firstRecords);
        response.responses().add(topicFetch("", secondTopicId, 0, secondRecords));
        return response;
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 20_000 })
    void offloadsAndRestoresThroughStoreStagesThatCannotBeConvertedToFutures(int recordCount) {
        var restricted = newFilter(
                resolver, withUnconvertibleStages(store), new FetchLimits(Integer.MAX_VALUE, recordCount));
        var produce = produceRequest(ORDERS_TOPIC, largeRecords(recordCount));
        runProduce(restricted, produce);
        var fetch = fetchResponse(ORDERS_TOPIC, firstProducedRecords(produce));

        runFetch(restricted, fetch);

        assertEquals(Errors.NONE.code(), firstFetchedPartition(fetch).errorCode());
        assertEquals(recordCount, offsets(firstFetchedPartition(fetch)).size());
        assertEveryValueRestored(firstFetchedPartition(fetch));
    }

    private static MemoryRecords largeRecords(int count) {
        return records(Collections.nCopies(count, new SimpleRecord(LARGE_VALUE)).toArray(SimpleRecord[]::new));
    }

    @Test
    void waitsForPendingStoreStagesThatCannotBeConvertedToFutures() {
        var fetch = fetchResponse(ORDERS_TOPIC, oneRecordBatches(0L, 2, storedEnvelope()));
        var restricted = newFilter(resolver, withUnconvertibleStages(store));
        var header = new ResponseHeaderData().setCorrelationId(7);
        store.delayGets(true);

        var pending = restricted.onFetchResponse(
                (short) 12, header, fetch, MockFilterContext.builder(header, fetch).build());

        assertTrue(store.completeNextPendingGet());
        assertTrue(store.completeNextPendingGet());
        pending.toCompletableFuture().join();
        assertServed(firstFetchedPartition(fetch), List.of(0L, 1L));
        assertEveryValueRestored(firstFetchedPartition(fetch));
    }

    @Test
    void downloadsAtMostEightValuesOfAResponseAtOnce() {
        var fetch = fetchOfOffloadedBatches(10);
        holdDownloads();

        var pending = startFetch(filter, fetch);
        assertDownloadsInFlight(8);
        completeDownloads(1);
        assertDownloadsInFlight(8);
        completeDownloads(9);
        awaitResult(pending);

        assertRestored(10, fetch);
    }

    @Test
    void returnsTheBatchesRestoredInTimeAndLeavesOutTheRest() {
        var fetch = fetchOfOffloadedBatches(3);
        holdDownloads();

        fetchRunningOutOfTimeAfter(2, filterOnTheTestClock(), fetch);

        assertRestored(2, fetch);
    }

    @Test
    void neverReturnsAHalfRestoredBatch() {
        var fetch = fetchOfABatchWithOneValueThenABatchWithTwo();
        holdDownloads();

        fetchRunningOutOfTimeAfter(2, filterOnTheTestClock(), fetch);

        assertRestored(1, fetch);
    }

    @Test
    void startsNoFurtherDownloadOnceTheTimeIsUp() {
        var fetch = fetchOfOffloadedBatches(10);
        holdDownloads();

        var pending = startFetch(filterOnTheTestClock(), fetch);
        passTheTimeBudget();
        completeDownloads(8);
        awaitResult(pending);

        assertDownloadsStarted(8);
        assertRestored(8, fetch);
    }

    @Test
    void failsAPartitionWhenTheFirstBatchOfTheResponseIsNotRestoredInTime() {
        var fetch = fetchOfOffloadedBatches(1);
        holdDownloads();

        fetchRunningOutOfTimeAfter(0, filterOnTheTestClock(), fetch);

        assertFailed(firstFetchedPartition(fetch), Errors.UNKNOWN_SERVER_ERROR);
    }

    @Test
    void returnsTheRecordsBeforeAFirstBatchThatIsNotRestoredInTime() {
        var fetch = fetchOfAPlainRecordThenAnOffloadedOne();
        holdDownloads();

        fetchRunningOutOfTimeAfter(0, filterOnTheTestClock(), fetch);

        assertServed(firstFetchedPartition(fetch), List.of(0L));
    }

    @Test
    void servesAPartitionThatRanOutOfTimeFirstInTheNextResponse() {
        var timed = filterOnTheTestClock();
        var first = fetchOfEightValuesAndOneMoreInASecondPartition();
        var second = fetchOfEightValuesAndOneMoreInASecondPartition();
        holdDownloads();

        fetchRunningOutOfTimeAfter(8, timed, first);
        fetchRunningOutOfTimeAfter(1, timed, second);

        assertServedPerPartition(List.of(8, 0), first);
        assertServedPerPartition(List.of(0, 1), second);
    }

    @Test
    void givesEachDownloadWhatIsLeftOfTheTimeBudget() {
        var fetch = fetchOfOffloadedBatches(9);
        holdDownloads();

        startFetch(filterOnTheTestClock(), fetch);
        assertLastTimeoutGiven(Duration.ofSeconds(15));
        clock.pass(Duration.ofSeconds(10));
        completeDownloads(1);

        assertLastTimeoutGiven(Duration.ofSeconds(5));
    }

    @Test
    void reportsAMissingObjectEvenWhenTheStoreAnswersAfterTheTimeIsUp() {
        var fetch = fetchOfOffloadedBatches(1);
        holdDownloads();

        var pending = startFetch(filterOnTheTestClock(), fetch);
        passTheTimeBudget();
        failTheNextDownload(ObjectStoreException.Reason.NOT_FOUND);
        awaitResult(pending);

        assertFailed(firstFetchedPartition(fetch), Errors.CORRUPT_MESSAGE);
    }

    @ParameterizedTest
    @CsvSource({ "NOT_FOUND, ACCESS_DENIED", "ACCESS_DENIED, NOT_FOUND" })
    void reportsAMissingObjectWhicheverDownloadFailsLast(
            ObjectStoreException.Reason earlier, ObjectStoreException.Reason later) {
        var fetch = fetchOfOffloadedBatches(2);
        holdDownloads();

        var pending = startFetch(filter, fetch);
        failTheNextDownload(earlier);
        failTheNextDownload(later);
        awaitResult(pending);

        assertFailed(firstFetchedPartition(fetch), Errors.CORRUPT_MESSAGE);
    }

    @Test
    void sizesTheRewriteForTheReturnedValuesOnly() {
        var fetch = fetchOfOffloadedBatches(8);
        var bufferSizes = new ArrayList<Integer>();
        holdDownloads();

        var pending = startFetchRecordingBufferSizes(filterOnTheTestClock(), fetch, bufferSizes);
        completeDownloads(1);
        passTheTimeBudget();
        failTheNextDownload(ObjectStoreException.Reason.TIMEOUT);
        completeDownloads(6);
        awaitResult(pending);

        assertRestored(1, fetch);
        assertOnlyTheSmallestBufferWasRequested(bufferSizes);
    }

    @Test
    void failsAPartitionWhoseTopicNameDoesNotArriveInTime() {
        var fetch = fetchResponse("", Uuid.randomUuid(), 0, singleRecord(storedEnvelope()));

        var pending = fetchWhileTopicNamesNeverArrive(filterOnTheTestClock(), fetch).result();
        assertFalse(pending.toCompletableFuture().isDone());
        runTheTimerSetFor(ClaimCheckFilter.STORE_TIME_BUDGET);

        assertTrue(pending.toCompletableFuture().isDone());
        assertFailed(firstFetchedPartition(fetch), Errors.UNKNOWN_SERVER_ERROR);
        assertDownloadsStarted(0);
    }

    @Test
    void failsAProduceRequestWhoseTopicNameDoesNotArriveInTime() {
        var produce = produceByTopicId(Uuid.randomUuid());

        var pending = produceWhileTopicNamesNeverArrive(filterOnTheTestClock(), produce);
        assertFalse(pending.toCompletableFuture().isDone());
        runTheTimerSetFor(ClaimCheckFilter.STORE_TIME_BUDGET);

        assertTrue(pending.toCompletableFuture().isDone());
        assertRejected(Errors.REQUEST_TIMED_OUT, pending);
        assertUploadsStarted(0);
    }

    @Test
    void leavesNoTimerBehindOnceTheTopicNamesArrive() {
        var fetch = fetchResponse("", Uuid.randomUuid(), 0, singleRecord(storedEnvelope()));

        fetchAnsweringTopicNames(filter, fetch, Set.of());

        assertRestored(1, fetch);
        assertEquals(List.of(), timers);
    }

    @Test
    void refusesToRunWithoutADispatchExecutor() {
        assertThrows(NullPointerException.class, () -> new ClaimCheckFilter(
                resolver, store, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, DEFAULT_LIMITS, null));
    }

    @Test
    void uploadsAtMostEightValuesOfARequestAtOnce() {
        var produce = produceOfLargeValues(10);
        holdUploads();

        var pending = startProduce(filter, produce);
        assertUploadsInFlight(8);
        completeUploads(1);
        assertUploadsInFlight(8);
        completeUploads(9);

        assertForwarded(pending);
        assertUploadsStarted(10);
    }

    @Test
    void failsAProduceRequestThatRunsOutOfTimeBeforeEveryUploadStarted() {
        var produce = produceOfLargeValues(10);
        holdUploads();

        var pending = startProduce(filterOnTheTestClock(), produce);
        passTheTimeBudget();
        completeUploads(8);

        assertRejected(Errors.REQUEST_TIMED_OUT, pending);
        assertUploadsStarted(8);
    }

    @Test
    void startsNoFurtherUploadOnceOneHasFailed() {
        var produce = produceOfLargeValues(10);
        holdUploads();
        failTheNextUpload();

        var pending = startProduce(filter, produce);
        completeUploads(8);

        assertRejected(Errors.REQUEST_TIMED_OUT, pending);
        assertUploadsStarted(8);
    }

    @Test
    void countsNoFailureOrCutForARoundTripThatSucceeds() {
        var fetch = fetchOfOffloadedBatches(2);

        runFetch(filter, fetch);

        assertEquals(0, countedFailuresAndCuts());
    }

    @Test
    void timesTheStoreCallsOfProduceAndFetch() {
        var fetch = fetchOfOffloadedBatches(2);

        runFetch(filter, fetch);

        assertEquals(1, successfulStoreCalls("put"));
        assertEquals(2, successfulStoreCalls("get"));
    }

    @ParameterizedTest
    @ValueSource(shorts = { -1, 0 })
    void countsAProduceRequestFailedByItsUpload(short acks) {
        store.failAllPuts(ObjectStoreException.Reason.ACCESS_DENIED);

        produceAndWait(produceRequest(acks, ORDERS_TOPIC, 0, singleRecord(bytesOf('F', 200))));

        assertEquals(1, produceRequestsFailed(Errors.REQUEST_TIMED_OUT));
        assertEquals(0, produceRequestsFailed(Errors.MESSAGE_TOO_LARGE));
    }

    @Test
    void countsAProduceRequestOnceUnderTheErrorOfItsOwnPartitions() {
        var produce = produceRequest(ORDERS_TOPIC, singleRecord(oversizedValue()));
        addPartition(produce, 1, singleRecord(oversizedValue()));
        addPartition(produce, 2, singleRecord(bytesOf('S', 10)));

        produceAndWait(produce);

        assertEquals(1, produceRequestsFailed(Errors.MESSAGE_TOO_LARGE));
        assertEquals(0, produceRequestsFailed(Errors.REQUEST_TIMED_OUT));
    }

    @ParameterizedTest
    @CsvSource({ "NOT_FOUND, CORRUPT_MESSAGE", "ACCESS_DENIED, UNKNOWN_SERVER_ERROR" })
    void countsEachFetchPartitionThatFailsByItsErrorCode(ObjectStoreException.Reason reason, Errors error) {
        var fetch = fetchOfEightValuesAndOneMoreInASecondPartition();
        store.failAllGets(reason);

        runFetch(filter, fetch);

        assertEquals(2, fetchPartitionsFailed(error));
        assertEquals(0, fetchPartitionsCut("fetch_limit"));
        assertEquals(0, fetchPartitionsCut("time_limit"));
    }

    @Test
    void countsAPartitionCutByTheFetchLimits() {
        var fetch = fetchOfOffloadedBatches(3);

        runFetch(filterLimitedTo(FetchLimits.DEFAULT_MAX_RESTORED_BYTES, 2), fetch);

        assertEquals(1, fetchPartitionsCut("fetch_limit"));
        assertEquals(0, fetchPartitionsCut("time_limit"));
        assertEquals(0, downloadsTimedOut());
    }

    @Test
    void countsAPartitionCutByTheTimeLimitAndTheDownloadsThatDidNotFinish() {
        var fetch = fetchOfOffloadedBatches(10);
        holdDownloads();

        fetchRunningOutOfTimeAfter(2, filterOnTheTestClock(), fetch);

        assertEquals(1, fetchPartitionsCut("time_limit"));
        assertEquals(0, fetchPartitionsCut("fetch_limit"));
        assertEquals(8, downloadsTimedOut());
    }

    @Test
    void countsAPartitionThatBothLimitsShortenAsCutByTime() {
        var envelope = storedEnvelope();
        var fetch = fetchResponse(ORDERS_TOPIC, oneRecordBatches(0L, 3, envelope));
        holdDownloads();
        var limitedToTwoRecords = filterOnTheTestClock(
                new FetchLimits(FetchLimits.DEFAULT_MAX_RESTORED_BYTES, 2));

        fetchRunningOutOfTimeAfter(1, limitedToTwoRecords, fetch);

        assertEquals(1, fetchPartitionsCut("time_limit"));
        assertEquals(0, fetchPartitionsCut("fetch_limit"));
    }

    @Test
    void countsAFirstBatchThatRanOutOfTimeAsAFailedPartitionRatherThanACut() {
        var fetch = fetchOfOffloadedBatches(1);
        holdDownloads();

        fetchRunningOutOfTimeAfter(0, filterOnTheTestClock(), fetch);

        assertEquals(1, fetchPartitionsFailed(Errors.UNKNOWN_SERVER_ERROR));
        assertEquals(0, fetchPartitionsCut("time_limit"));
        assertEquals(1, downloadsTimedOut());
    }

    private void produceAndWait(ProduceRequestData request) {
        var header = new RequestHeaderData().setCorrelationId(44);
        filter.onProduceRequest((short) 9, header, request, realResultContext(header, request))
                .toCompletableFuture()
                .join();
    }

    private static byte[] oversizedValue() {
        return bytesOf('L', (int) MAX_VALUE_BYTES + 1);
    }

    private static void addPartition(ProduceRequestData request, int partition, MemoryRecords records) {
        request.topicData().iterator().next().partitionData().add(
                new ProduceRequestData.PartitionProduceData().setIndex(partition).setRecords(records));
    }

    private double produceRequestsFailed(Errors error) {
        return counted("claim_check_produce_requests_failed", "error", error.name());
    }

    private double fetchPartitionsFailed(Errors error) {
        return counted("claim_check_fetch_partitions_failed", "error", error.name());
    }

    private double fetchPartitionsCut(String cause) {
        return counted("claim_check_fetch_partitions_cut", "cause", cause);
    }

    private double downloadsTimedOut() {
        return meters.get("claim_check_fetch_downloads_timed_out").counter().count();
    }

    private double counted(String name, String tag, String value) {
        return meters.get(name).tag(tag, value).counter().count();
    }

    private double countedFailuresAndCuts() {
        return meters.getMeters().stream()
                .filter(meter -> meter instanceof Counter)
                .mapToDouble(meter -> ((Counter) meter).count())
                .sum();
    }

    private long successfulStoreCalls(String operation) {
        return meters.get("claim_check_store_call_duration")
                .tag("operation", operation)
                .tag("outcome", "success")
                .timer()
                .count();
    }

    private FetchResponseData fetchOfOffloadedBatches(int count) {
        return fetchResponse(ORDERS_TOPIC, oneRecordBatches(0L, count, storedEnvelope()));
    }

    private FetchResponseData fetchOfABatchWithOneValueThenABatchWithTwo() {
        var envelope = storedEnvelope();
        return fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(envelope), batch(envelope, envelope)));
    }

    private FetchResponseData fetchOfAPlainRecordThenAnOffloadedOne() {
        return fetchResponse(ORDERS_TOPIC, recordBatches(
                CompressionType.NONE, batch(bytesOf('S', 10)), batch(storedEnvelope())));
    }

    private FetchResponseData fetchOfEightValuesAndOneMoreInASecondPartition() {
        var fetch = fetchOfOffloadedBatches(8);
        fetch.responses().getFirst().partitions().add(
                new FetchResponseData.PartitionData()
                        .setPartitionIndex(1)
                        .setErrorCode(Errors.NONE.code())
                        .setRecords(singleRecord(storedEnvelope())));
        return fetch;
    }

    private static ProduceRequestData produceOfLargeValues(int count) {
        return produceRequest(ORDERS_TOPIC, largeRecords(count));
    }

    private void holdDownloads() {
        store.delayGets(true);
    }

    private void holdUploads() {
        store.delayPuts(true);
    }

    private void failTheNextUpload() {
        store.failNextPut(ObjectStoreException.Reason.OTHER);
    }

    private void failTheNextDownload(ObjectStoreException.Reason reason) {
        store.failNextGet(reason);
        completeDownloads(1);
    }

    private void fetchRunningOutOfTimeAfter(
            int completedDownloads, ClaimCheckFilter targetFilter, FetchResponseData fetch) {
        var pending = startFetch(targetFilter, fetch);
        completeDownloads(completedDownloads);
        runOutOfTime();
        awaitResult(pending);
    }

    private static void awaitResult(CompletionStage<?> pending) {
        pending.toCompletableFuture().join();
    }

    private void assertDownloadsInFlight(int expected) {
        assertEquals(expected, store.pendingGetCount());
    }

    private void assertUploadsInFlight(int expected) {
        assertEquals(expected, store.pendingPutCount());
    }

    private void assertDownloadsStarted(int expected) {
        assertEquals(expected, store.getCount());
    }

    private void assertUploadsStarted(int expected) {
        assertEquals(expected, store.putCount());
    }

    private void assertLastTimeoutGiven(Duration expected) {
        assertEquals(expected, store.timeouts().getLast());
    }

    private static void assertRestored(int records, FetchResponseData fetch) {
        assertServed(firstFetchedPartition(fetch), LongStream.range(0, records).boxed().toList());
        assertEveryValueRestored(firstFetchedPartition(fetch));
    }

    private static void assertServedPerPartition(List<Integer> expectedRecords, FetchResponseData fetch) {
        assertEquals(expectedRecords, restoredPerPartition(fetch));
        fetch.responses().getFirst().partitions()
                .forEach(partition -> assertEquals(Errors.NONE.code(), partition.errorCode()));
    }

    private static void assertForwarded(CompletionStage<RequestFilterResult> pending) {
        assertFalse(pending.toCompletableFuture().join().shortCircuitResponse());
    }

    private static void assertRejected(Errors expected, CompletionStage<RequestFilterResult> pending) {
        assertEquals(expected.code(), firstProduceErrorCode(pending.toCompletableFuture().join()));
    }

    private ClaimCheckFilter filterOnTheTestClock() {
        return filterOnTheTestClock(DEFAULT_LIMITS);
    }

    private ClaimCheckFilter filterOnTheTestClock(FetchLimits limits) {
        return new ClaimCheckFilter(
                resolver, store, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, limits,
                sameThreadDispatch(), clock, metrics);
    }

    private FilterDispatchExecutor sameThreadDispatch() {
        return (FilterDispatchExecutor) Proxy.newProxyInstance(
                FilterDispatchExecutor.class.getClassLoader(),
                new Class<?>[] { FilterDispatchExecutor.class },
                (proxy, method, args) -> {
                    if (method.getName().equals("completeOnFilterDispatchThread")) {
                        return args[0];
                    }
                    if (method.getName().equals("schedule")) {
                        return setTimer((Runnable) args[0], Duration.of((long) args[1], ((TimeUnit) args[2]).toChronoUnit()));
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private ScheduledFuture<?> setTimer(Runnable task, Duration delay) {
        var timer = new Timer(task, delay);
        timers.add(timer);
        return (ScheduledFuture<?>) Proxy.newProxyInstance(
                ScheduledFuture.class.getClassLoader(),
                new Class<?>[] { ScheduledFuture.class },
                (proxy, method, args) -> {
                    if (method.getName().equals("cancel")) {
                        return timers.remove(timer);
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private void runTheTimerSetFor(Duration delay) {
        assertEquals(List.of(delay), timers.stream().map(Timer::delay).toList());
        clock.pass(delay);
        timers.removeFirst().task().run();
    }

    private record Timer(Runnable task, Duration delay) {
    }

    private static ProduceRequestData produceByTopicId(Uuid topicId) {
        var request = produceRequest("", largeRecords(1));
        request.topicData().iterator().next().setTopicId(topicId);
        return request;
    }

    private static CompletionStage<RequestFilterResult> produceWhileTopicNamesNeverArrive(
            ClaimCheckFilter targetFilter, ProduceRequestData request) {
        var header = new RequestHeaderData().setCorrelationId(10);
        var delegate = MockFilterContext.builder(header, request).build();
        var context = answeringTopicNames(delegate, topicIds -> new CompletableFuture<>());
        return targetFilter.onProduceRequest((short) 13, header, request, context);
    }

    private void passTheTimeBudget() {
        clock.pass(ClaimCheckFilter.STORE_TIME_BUDGET);
    }

    private void runOutOfTime() {
        passTheTimeBudget();
        store.timeOutPendingOperations();
    }

    private void completeDownloads(int count) {
        for (int i = 0; i < count; i++) {
            assertTrue(store.completeNextPendingGet());
        }
    }

    private void completeUploads(int count) {
        for (int i = 0; i < count; i++) {
            assertTrue(store.completeNextPendingPut());
        }
    }

    private static CompletionStage<ResponseFilterResult> startFetch(
            ClaimCheckFilter targetFilter, FetchResponseData response) {
        var header = new ResponseHeaderData().setCorrelationId(8);
        return targetFilter.onFetchResponse(
                (short) 12, header, response, MockFilterContext.builder(header, response).build());
    }

    private static CompletionStage<ResponseFilterResult> startFetchRecordingBufferSizes(
            ClaimCheckFilter targetFilter, FetchResponseData response, List<Integer> bufferSizes) {
        var header = new ResponseHeaderData().setCorrelationId(8);
        var context = recordingBufferSizes(MockFilterContext.builder(header, response).build(), bufferSizes);
        return targetFilter.onFetchResponse((short) 12, header, response, context);
    }

    private static FilterContext recordingBufferSizes(FilterContext delegate, List<Integer> bufferSizes) {
        return (FilterContext) Proxy.newProxyInstance(
                FilterContext.class.getClassLoader(),
                new Class<?>[] { FilterContext.class },
                (proxy, method, args) -> {
                    if (method.getName().equals("createByteBufferOutputStream")) {
                        bufferSizes.add((Integer) args[0]);
                    }
                    return method.invoke(delegate, args);
                });
    }

    private static void assertOnlyTheSmallestBufferWasRequested(List<Integer> bufferSizes) {
        assertEquals(List.of(SMALLEST_REWRITE_BUFFER), bufferSizes);
    }

    private static CompletionStage<RequestFilterResult> startProduce(
            ClaimCheckFilter targetFilter, ProduceRequestData request) {
        var header = new RequestHeaderData().setCorrelationId(9);
        return targetFilter.onProduceRequest(
                (short) 9, header, request, MockFilterContext.builder(header, request).build());
    }

    private static final class TestClock implements LongSupplier {
        private long nanos;

        void pass(Duration duration) {
            nanos += duration.toNanos();
        }

        @Override
        public long getAsLong() {
            return nanos;
        }
    }

    private static ObjectStore withUnconvertibleStages(ObjectStore delegate) {
        return (ObjectStore) Proxy.newProxyInstance(
                ObjectStore.class.getClassLoader(),
                new Class<?>[] { ObjectStore.class },
                (proxy, method, args) -> {
                    var result = method.invoke(delegate, args);
                    return result instanceof CompletionStage<?> stage ? asUnconvertibleStage(stage) : result;
                });
    }

    private static Object asUnconvertibleStage(CompletionStage<?> stage) {
        return Proxy.newProxyInstance(
                CompletionStage.class.getClassLoader(),
                new Class<?>[] { CompletionStage.class },
                (proxy, method, args) -> {
                    if (method.getName().equals("toCompletableFuture")) {
                        throw new UnsupportedOperationException("this stage does not interoperate");
                    }
                    var result = method.invoke(stage, args);
                    return result instanceof CompletionStage<?> next ? asUnconvertibleStage(next) : result;
                });
    }

    private record FetchAwaitingTopicNames(Set<Uuid> askedFor, CompletionStage<ResponseFilterResult> result) {
    }

    private static FetchAwaitingTopicNames fetchWhileTopicNamesNeverArrive(
            ClaimCheckFilter targetFilter, FetchResponseData response) {
        var header = new ResponseHeaderData().setCorrelationId(4);
        var delegate = MockFilterContext.builder(header, response).build();
        var askedFor = new HashSet<Uuid>();
        var context = answeringTopicNames(delegate, topicIds -> {
            askedFor.addAll(topicIds);
            return new CompletableFuture<>();
        });
        return new FetchAwaitingTopicNames(
                askedFor, targetFilter.onFetchResponse((short) 13, header, response, context));
    }

    private static List<Set<Uuid>> fetchAnsweringTopicNames(
            ClaimCheckFilter targetFilter, FetchResponseData response, Set<Uuid> unresolvable) {
        var header = new ResponseHeaderData().setCorrelationId(5);
        var builder = MockFilterContext.builder(header, response);
        for (var topic : response.responses()) {
            if (unresolvable.contains(topic.topicId())) {
                builder.withTopicNameError(
                        topic.topicId(), new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID, "unknown"));
            } else {
                builder.withTopicName(topic.topicId(), ORDERS_TOPIC);
            }
        }
        var delegate = builder.build();
        var lookups = new ArrayList<Set<Uuid>>();
        var context = answeringTopicNames(delegate, topicIds -> {
            lookups.add(topicIds);
            return delegate.topicNames(topicIds);
        });
        targetFilter.onFetchResponse((short) 13, header, response, context).toCompletableFuture().join();
        return lookups;
    }

    private static FilterContext answeringTopicNames(
            FilterContext delegate, Function<Set<Uuid>, Object> answer) {
        return (FilterContext) Proxy.newProxyInstance(
                FilterContext.class.getClassLoader(),
                new Class<?>[] { FilterContext.class },
                (proxy, method, args) -> {
                    if (method.getName().equals("topicNames")) {
                        return answer.apply(((Collection<?>) args[0]).stream()
                                .map(Uuid.class::cast)
                                .collect(Collectors.toSet()));
                    }
                    return method.invoke(delegate, args);
                });
    }

    private ClaimCheckFilter newFilter(StorageResolver customResolver, ObjectStore customStore) {
        return newFilter(customResolver, customStore, DEFAULT_LIMITS);
    }

    private ClaimCheckFilter newFilter(
            StorageResolver customResolver, ObjectStore customStore, FetchLimits limits) {
        return new ClaimCheckFilter(
                customResolver, customStore, codec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES, limits, sameThreadDispatch(),
                System::nanoTime, metrics);
    }

    private ReferenceTrackingCodec trackTheDecodedEnvelopes() {
        return new ReferenceTrackingCodec();
    }

    private CompletionStage<ResponseFilterResult> fetchWithDownloadsPending(
            EnvelopeCodec envelopeCodec, FetchResponseData fetch) {
        store.delayGets(true);
        var limited = new ClaimCheckFilter(
                resolver, store, envelopeCodec, DEFAULT_THRESHOLD, MAX_VALUE_BYTES,
                new FetchLimits(FetchLimits.DEFAULT_MAX_RESTORED_BYTES, PENDING_FETCH_RECORD_LIMIT),
                sameThreadDispatch(),
                System::nanoTime, metrics);
        return startFetch(limited, fetch);
    }

    private static MemoryRecords batchesOf(int envelopes, int envelopesPerBatch, byte[] envelope) {
        var values = new byte[envelopesPerBatch][];
        Arrays.fill(values, envelope);
        var batches = new byte[envelopes / envelopesPerBatch][][];
        Arrays.fill(batches, values);
        return recordBatches(CompressionType.NONE, batches);
    }

    private static final class ReferenceTrackingCodec extends EnvelopeCodec {

        private static final int MAX_COLLECTION_ATTEMPTS = 100;

        private final List<WeakReference<ClaimCheckEnvelope>> decoded = new ArrayList<>();

        @Override
        public Optional<ClaimCheckEnvelope> decodeBuffer(ByteBuffer value) {
            var envelope = super.decodeBuffer(value);
            envelope.ifPresent(found -> decoded.add(new WeakReference<>(found)));
            return envelope;
        }

        int decodedEnvelopes() {
            return decoded.size();
        }

        long envelopesStillReferenced() {
            awaitACollection();
            return decoded.stream().filter(reference -> reference.get() != null).count();
        }

        private static void awaitACollection() {
            var canary = new WeakReference<>(new Object());
            for (int attempt = 0; attempt < MAX_COLLECTION_ATTEMPTS && canary.get() != null; attempt++) {
                System.gc();
            }
            assertNull(canary.get(), "no garbage collection ran, so references cannot be counted");
        }
    }

    private ClaimCheckFilter filterLimitedTo(long maxBytes, int maxRecords) {
        return newFilter(resolver, store, new FetchLimits(maxBytes, maxRecords));
    }

    private byte[] storedEnvelope() {
        return offloadAndGetEnvelope(ORDERS_TOPIC, LARGE_VALUE);
    }

    private byte[] envelopeDeclaring(long originalSize) {
        return codec.encode(new ClaimCheckEnvelope(
                originalSize, ClaimCheckSupport.sha256(LARGE_VALUE), ORDERS_STORAGE_ID));
    }

    private static byte[][] batch(byte[]... values) {
        return values;
    }

    private static void leaveMorePartitionsWaitingThanAreRemembered(ClaimCheckFilter limited, byte[] envelope) {
        runFetch(limited, fetchOfPartitions(envelope, IntStream.rangeClosed(0, 1001).toArray()));
    }

    private static FetchResponseData fetchTwoPartitions(ClaimCheckFilter limited, byte[] envelope) {
        var fetch = twoPartitionFetch(envelope);
        runFetch(limited, fetch);
        return fetch;
    }

    private static void addPartition(FetchResponseData fetch, MemoryRecords records) {
        fetch.responses().add(topicFetch(ORDERS_TOPIC, Uuid.ZERO_UUID, 1, records));
    }

    private static FetchResponseData.PartitionData firstPartitionOfTopic(FetchResponseData fetch, int topic) {
        return fetch.responses().get(topic).partitions().getFirst();
    }

    private static void assertServed(FetchResponseData.PartitionData partition, List<Long> expectedOffsets) {
        assertEquals(Errors.NONE.code(), partition.errorCode());
        assertEquals(expectedOffsets, offsets(partition));
    }

    private static void assertFailed(FetchResponseData.PartitionData partition, Errors expected) {
        assertEquals(expected.code(), partition.errorCode());
        assertEquals(0, ((MemoryRecords) partition.records()).sizeInBytes());
    }

    private static void assertEveryValueRestored(FetchResponseData.PartitionData partition) {
        collectRecords((MemoryRecords) partition.records())
                .forEach(record -> assertArrayEquals(LARGE_VALUE, toBytes(record.value())));
    }

    private static void assertOneBatchCompressedWith(
            CompressionType expected, FetchResponseData.PartitionData partition) {
        var batches = collectBatches((MemoryRecords) partition.records());
        assertEquals(1, batches.size());
        assertEquals(expected, batches.getFirst().compressionType());
    }

    private static void assertEndsWithAControlBatch(int batchCount, FetchResponseData.PartitionData partition) {
        var batches = collectBatches((MemoryRecords) partition.records());
        assertEquals(batchCount, batches.size());
        assertTrue(batches.getLast().isControlBatch());
    }

    private static List<Long> offsets(FetchResponseData.PartitionData partition) {
        return collectRecords((MemoryRecords) partition.records()).stream().map(Record::offset).toList();
    }

    private static List<Integer> restoredPerPartition(FetchResponseData response) {
        return response.responses().getFirst().partitions().stream()
                .map(partition -> offsets(partition).size())
                .toList();
    }

    private static FetchResponseData twoPartitionFetch(byte[] envelope) {
        var response = fetchResponse(ORDERS_TOPIC, oneRecordBatches(0L, 2, envelope));
        response.responses().getFirst().partitions().add(
                new FetchResponseData.PartitionData()
                        .setPartitionIndex(1)
                        .setErrorCode(Errors.NONE.code())
                        .setRecords(oneRecordBatches(0L, 2, envelope)));
        return response;
    }

    private static FetchResponseData fetchOfPartitions(byte[] envelope, int... partitions) {
        var topic = new FetchResponseData.FetchableTopicResponse().setTopic(ORDERS_TOPIC).setTopicId(Uuid.ZERO_UUID);
        for (int partition : partitions) {
            topic.partitions().add(
                    new FetchResponseData.PartitionData()
                            .setPartitionIndex(partition)
                            .setErrorCode(Errors.NONE.code())
                            .setRecords(singleRecord(envelope)));
        }
        var response = new FetchResponseData();
        response.responses().add(topic);
        return response;
    }

    private static MemoryRecords recordBatches(CompressionType compressionType, byte[][]... batches) {
        var builder = new BatchAwareMemoryRecordsBuilder(new ByteBufferOutputStream(2048));
        long offset = 0L;
        for (var values : batches) {
            builder.addBatch(RecordBatch.CURRENT_MAGIC_VALUE, Compression.of(compressionType).build(),
                    TimestampType.CREATE_TIME, offset, RecordBatch.NO_TIMESTAMP,
                    -1L, (short) -1, -1, false, false, 0, RecordBatch.NO_TIMESTAMP);
            for (var value : values) {
                builder.appendWithOffset(offset++, 1L, null, value, Record.EMPTY_HEADERS);
            }
        }
        return builder.build();
    }

    private void assertFetchError(String topic, byte[] rawValue, Errors expectedError) {
        var fetch = fetchResponse(topic, singleRecord(rawValue));
        runFetch(filter, fetch);
        var part = firstFetchedPartition(fetch);
        assertEquals(expectedError.code(), part.errorCode());
        assertEquals(0, ((MemoryRecords) part.records()).sizeInBytes());
    }

    private List<byte[]> valuesThatStartLikeAnEnvelope() {
        return List.of(
                utf8("KRC1"),
                utf8("KRC1 is only how this text starts"),
                envelopeDeclaring(LARGE_VALUE.length),
                startingWithMagic((int) DEFAULT_THRESHOLD));
    }

    private static byte[] startingWithMagic(int length) {
        return utf8("KRC1" + "x".repeat(length - "KRC1".length()));
    }

    private MemoryRecords produceOrders(List<byte[]> values) {
        var simpleRecords = values.stream()
                .map(value -> new SimpleRecord(1L, null, value))
                .toArray(SimpleRecord[]::new);
        var produce = produceRequest(ORDERS_TOPIC, records(simpleRecords));
        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        return firstProducedRecords(produce);
    }

    private MemoryRecords fetchOrders(MemoryRecords stored) {
        var fetch = fetchResponse(ORDERS_TOPIC, stored);
        runFetch(filter, fetch);
        var partition = firstFetchedPartition(fetch);
        assertEquals(Errors.NONE.code(), partition.errorCode());
        return (MemoryRecords) partition.records();
    }

    private void assertEachStoredAsReference(List<byte[]> values, MemoryRecords stored) {
        var expectedDigests = values.stream().map(ClaimCheckSupport::sha256).toArray();
        var referencedDigests = valuesOf(stored).stream()
                .map(value -> codec.decode(value).orElseThrow().sha256())
                .toArray();
        assertEquals(values.size(), store.putCount());
        assertArrayEquals(expectedDigests, referencedDigests);
    }

    private static void assertValues(List<byte[]> expected, MemoryRecords records) {
        assertArrayEquals(expected.toArray(), valuesOf(records).toArray());
    }

    private static List<byte[]> valuesOf(MemoryRecords records) {
        return collectRecords(records).stream().map(record -> toBytes(record.value())).toList();
    }

    private byte[] offloadAndGetEnvelope(String topic, byte[] payload) {
        var produce = produceRequest(topic, singleRecord(payload));
        assertFalse(runProduce(filter, produce).shortCircuitResponse());
        return toBytes(collectRecords(firstProducedRecords(produce)).getFirst().value());
    }

    private static RequestFilterResult runProduce(ClaimCheckFilter targetFilter, ProduceRequestData request) {
        var header = new RequestHeaderData().setCorrelationId(1);
        return targetFilter.onProduceRequest(
                (short) 9, header, request, MockFilterContext.builder(header, request).build()
        ).toCompletableFuture().join();
    }

    private static ResponseFilterResult runFetch(ClaimCheckFilter targetFilter, FetchResponseData response) {
        var header = new ResponseHeaderData().setCorrelationId(2);
        return targetFilter.onFetchResponse(
                (short) 12, header, response, MockFilterContext.builder(header, response).build()
        ).toCompletableFuture().join();
    }

    private static void runFetchByTopicId(
            ClaimCheckFilter targetFilter, FetchResponseData response, Uuid knownId, Uuid unknownId) {
        var header = new ResponseHeaderData().setCorrelationId(3);
        var context = MockFilterContext.builder(header, response)
                .withTopicName(knownId, ORDERS_TOPIC)
                .withTopicNameError(unknownId, new TopicNameMappingException(Errors.UNKNOWN_TOPIC_ID, "unknown"))
                .build();
        targetFilter.onFetchResponse((short) 13, header, response, context).toCompletableFuture().join();
    }

    private static FilterContext realResultContext(RequestHeaderData header, ProduceRequestData request) {
        var delegate = MockFilterContext.builder(header, request).build();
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
        var response = assertInstanceOf(ProduceResponseData.class, result.message());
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
        var batch = records.batches().iterator().next();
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
        for (var rec : records) {
            builder.appendWithOffset(offset++, rec.timestamp(), rec.key(), rec.value(), rec.headers());
        }
        return builder.build();
    }

    private static MemoryRecords legacyBatches(byte magic, byte[][]... batches) {
        var buffer = ByteBuffer.allocate(1 << 20);
        long offset = 0L;
        for (var values : batches) {
            var builder = MemoryRecords.builder(buffer, magic, Compression.of(CompressionType.GZIP).build(),
                    TimestampType.CREATE_TIME, offset);
            for (var value : values) {
                builder.appendWithOffset(offset++, 1L, null, value);
            }
            builder.close();
        }
        return MemoryRecords.readableRecords(buffer.flip());
    }

    private static MemoryRecords oneRecordBatches(long firstOffset, int count, byte[] value) {
        var builder = new BatchAwareMemoryRecordsBuilder(new ByteBufferOutputStream(2048));
        for (int i = 0; i < count; i++) {
            long offset = firstOffset + i;
            builder.addBatch(RecordBatch.CURRENT_MAGIC_VALUE, Compression.NONE, TimestampType.CREATE_TIME,
                    offset, RecordBatch.NO_TIMESTAMP, -1L, (short) -1, -1, false, false, 0, RecordBatch.NO_TIMESTAMP);
            builder.appendWithOffset(offset, 1L, null, value, Record.EMPTY_HEADERS);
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

        var control = MemoryRecords.withEndTransactionMarker(
                2L, 102L, 0, 99L, (short) 1, new EndTransactionMarker(ControlRecordType.COMMIT, 0));
        for (var controlBatch : control.batches()) {
            builder.writeBatch(controlBatch);
        }
        return builder.build();
    }

    private static List<Record> collectRecords(MemoryRecords records) {
        var list = new ArrayList<Record>();
        for (var batch : records.batches()) {
            for (var rec : batch) {
                list.add(rec);
            }
        }
        return list;
    }

    private static List<RecordBatch> collectBatches(MemoryRecords records) {
        var list = new ArrayList<RecordBatch>();
        for (var batch : records.batches()) {
            list.add(batch);
        }
        return list;
    }

    private static StorageResolver createResolver(
            List<RawStorageMapping> mappings,
            List<TopicOwnership> ownershipRules
    ) {
        var staticSource = new MappingSource() {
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
        var bytes = new byte[length];
        Arrays.fill(bytes, (byte) ch);
        return bytes;
    }

    private static byte[] toBytes(ByteBuffer buf) {
        assertNotNull(buf);
        return ClaimCheckSupport.copyBytes(buf);
    }
}
