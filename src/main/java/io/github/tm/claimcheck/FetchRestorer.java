/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.transform.RecordStream;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.envelope.InvalidEnvelopeException;
import io.github.tm.claimcheck.mapping.FetchResolution;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Handles the fetch side of the claim-check filter: scans partitions for {@code KRC1} envelopes,
 * resolves Fetch v13+ topic IDs and storage mappings, downloads and verifies payloads
 * asynchronously, and isolates failures to the affected partition (ADR 0004, ADR 0006).
 *
 * <p>One response restores no more than its {@link FetchLimits} allow, apart from a first batch
 * that exceeds them alone. A partition is cut before the first batch that does not fit, and the
 * consumer fetches the rest again. An envelope that cannot be restored fails its partition only when
 * its batch is within the limits, so the batches before a cut still reach the consumer. Partitions
 * that received no restored batch are served first in the next response on this connection, so none
 * waits for good behind the others (ADR 0012).
 */
final class FetchRestorer {

    private static final Logger LOGGER = LoggerFactory.getLogger(FetchRestorer.class);
    private static final int MAX_ABSENT_WAITING_PARTITIONS = 1000;
    private static final long MORE_THAN_ANY_BYTE_LIMIT = Integer.MAX_VALUE + 1L;

    private final StorageResolver resolver;
    private final ObjectStore objectStore;
    private final EnvelopeCodec envelopeCodec;
    private final long maxValueBytes;
    private final FetchLimits fetchLimits;
    private final FilterDispatchExecutor dispatchExecutor;
    private final WaitingTurns<PartitionId> waitingPartitions = new WaitingTurns<>(MAX_ABSENT_WAITING_PARTITIONS);

    FetchRestorer(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long maxValueBytes,
            FetchLimits fetchLimits,
            FilterDispatchExecutor dispatchExecutor
    ) {
        this.resolver = resolver;
        this.objectStore = objectStore;
        this.envelopeCodec = envelopeCodec;
        this.maxValueBytes = maxValueBytes;
        this.fetchLimits = fetchLimits;
        this.dispatchExecutor = dispatchExecutor;
    }

    CompletionStage<ResponseFilterResult> restore(
            ResponseHeaderData header,
            FetchResponseData response,
            FilterContext context
    ) {
        if (!waitingPartitions.isEmpty()) {
            waitingPartitions.noteResponse(partitionIds(response));
        }
        var scanned = scanResponse(response);
        if (scanned.isEmpty()) {
            return context.forwardResponse(header, response);
        }
        var plans = waitingPartitions.longestWaitingFirst(scanned, PartitionPlan::id);
        var admission = new Admission(new FetchAllowance(fetchLimits));
        return admitInTurn(plans, admission, context)
                .thenCompose(ignored -> download(header, response, plans, admission.tasks, context));
    }

    private List<PartitionPlan> scanResponse(FetchResponseData response) {
        var plans = new ArrayList<PartitionPlan>();
        for (var topicResponse : response.responses()) {
            for (var partitionData : topicResponse.partitions()) {
                if (partitionData.errorCode() != Errors.NONE.code()) {
                    continue;
                }
                ClaimCheckSupport.nonEmptyMemoryRecords(partitionData.records())
                        .flatMap(records -> scanPartition(topicResponse, partitionData, records))
                        .ifPresent(plans::add);
            }
        }
        return plans;
    }

    private Optional<PartitionPlan> scanPartition(
            FetchResponseData.FetchableTopicResponse topicResponse,
            FetchResponseData.PartitionData partitionData,
            MemoryRecords memoryRecords
    ) {
        var plan = new PartitionPlan(topicResponse, partitionData, memoryRecords);
        RecordStream.ofRecordsWithIndex(memoryRecords).forEachRecord((batch, record, index) -> {
            if (!plan.hasDefectBefore(batch.lastOffset())) {
                inspectRecord(record.value(), index, batch.lastOffset(), plan);
            }
        });
        return plan.requiresProcessing() ? Optional.of(plan) : Optional.empty();
    }

    private void inspectRecord(ByteBuffer valueBuf, int recordIndex, long batchOffset, PartitionPlan plan) {
        Optional<ClaimCheckEnvelope> decoded;
        try {
            decoded = envelopeCodec.decodeBuffer(valueBuf);
        } catch (InvalidEnvelopeException e) {
            plan.batchAt(batchOffset).addUnrestorable(0, new MalformedEnvelope());
            return;
        }
        if (decoded.isEmpty()) {
            return;
        }

        var envelope = decoded.get();
        if (envelope.originalSize() > maxValueBytes) {
            plan.batchAt(batchOffset).addUnrestorable(
                    Math.min(envelope.originalSize(), MORE_THAN_ANY_BYTE_LIMIT),
                    new OversizedEnvelope(envelope.originalSize()));
            return;
        }
        plan.batchAt(batchOffset).add(new EnvelopeRef(recordIndex, envelope));
    }

    /**
     * Admits the partitions one at a time, in turn order, so that each is decided once. A partition's
     * topic name is looked up only when it is next in line and would download, together with the
     * names of those that would download after it if it and they succeed.
     */
    private CompletionStage<Void> admitInTurn(
            List<PartitionPlan> plans, Admission admission, FilterContext context) {
        var turns = IntStream.range(0, plans.size()).boxed().toList();
        return ClaimCheckSupport.runSequentially(turns, turn ->
                lookUpTopicNamesIfNeeded(plans.subList(turn, plans.size()), admission.allowance, context)
                        .thenApply(ignored -> {
                            admit(plans.get(turn), admission);
                            return true;
                        }));
    }

    private CompletionStage<Void> lookUpTopicNamesIfNeeded(
            List<PartitionPlan> remaining, FetchAllowance taken, FilterContext context) {
        var next = remaining.getFirst();
        if (!next.awaitsTopicName || !wouldDownload(next, new FetchAllowance(taken))) {
            return CompletableFuture.completedStage(null);
        }
        var topicIds = topicIdsThatWouldDownload(remaining, new FetchAllowance(taken));
        return context.topicNames(topicIds)
                .thenAccept(topicNames -> resolveTopicNames(remaining, topicIds, topicNames));
    }

    private static Set<Uuid> topicIdsThatWouldDownload(List<PartitionPlan> plans, FetchAllowance allowance) {
        var ids = new LinkedHashSet<Uuid>();
        var left = allowance;
        for (var plan : plans) {
            var leftWithPlan = new FetchAllowance(left);
            if (wouldDownload(plan, leftWithPlan)) {
                left = leftWithPlan;
                if (plan.awaitsTopicName) {
                    ids.add(plan.topicResponse.topicId());
                }
            }
            if (left.hasNoRecordsLeft()) {
                break;
            }
        }
        return ids;
    }

    private static boolean wouldDownload(PartitionPlan plan, FetchAllowance allowance) {
        var batches = batchesWithin(plan, allowance);
        return !batches.isEmpty() && batches.getLast().defect == null;
    }

    private static void resolveTopicNames(
            List<PartitionPlan> plans, Set<Uuid> lookedUp, TopicNameMapping topicNames) {
        for (var plan : plans) {
            if (plan.awaitsTopicName && lookedUp.contains(plan.topicResponse.topicId())) {
                plan.resolvedTopic = ClaimCheckSupport.resolveTopicName(
                        plan.topicResponse.topic(), plan.topicResponse.topicId(), topicNames);
                plan.awaitsTopicName = false;
            }
        }
    }

    private void admit(PartitionPlan plan, Admission admission) {
        var allowanceWithPlan = new FetchAllowance(admission.allowance);
        var tasks = admitBatches(plan, allowanceWithPlan);
        if (plan.isFailed()) {
            waitingPartitions.stopWaiting(plan.id());
            return;
        }
        admission.allowance = allowanceWithPlan;
        admission.tasks.addAll(tasks);
        if (tasks.isEmpty()) {
            waitingPartitions.startWaiting(plan.id());
        } else {
            waitingPartitions.stopWaiting(plan.id());
        }
    }

    private CompletionStage<ResponseFilterResult> download(
            ResponseHeaderData header,
            FetchResponseData response,
            List<PartitionPlan> plans,
            List<DownloadTask> tasks,
            FilterContext context
    ) {
        if (tasks.isEmpty()) {
            applyPlans(plans, context);
            return context.forwardResponse(header, response);
        }
        return ClaimCheckSupport.runSequentially(tasks, this::downloadOne)
                .thenApply(ignored -> {
                    applyPlans(plans, context);
                    return context.responseFilterResultBuilder().forward(header, response).build();
                });
    }

    private List<DownloadTask> admitBatches(PartitionPlan plan, FetchAllowance allowance) {
        var admitted = batchesWithin(plan, allowance);
        plan.cutAfter(admitted.size());
        if (admitted.isEmpty()) {
            return List.of();
        }
        var defect = admitted.getLast().defect;
        if (defect != null) {
            failOn(plan, defect);
            return List.of();
        }
        if (plan.resolvedTopic == null) {
            plan.fail(Errors.UNKNOWN_SERVER_ERROR);
            LOGGER.warn("Failed to resolve topicId on fetch partition={}", plan.partitionIndex());
            return List.of();
        }
        return resolveBatches(plan, admitted);
    }

    private static List<PlannedBatch> batchesWithin(PartitionPlan plan, FetchAllowance allowance) {
        var taken = new ArrayList<PlannedBatch>();
        for (var batch : plan.batches.values()) {
            if (!allowance.tryTake(batch.declaredBytes, batch.envelopeCount)) {
                break;
            }
            taken.add(batch);
        }
        return taken;
    }

    private List<DownloadTask> resolveBatches(PartitionPlan plan, List<PlannedBatch> batches) {
        var tasks = new ArrayList<DownloadTask>();
        for (var batch : batches) {
            for (var ref : batch.envelopes) {
                var task = resolveEnvelopeTask(plan, plan.resolvedTopic, ref);
                if (task.isEmpty()) {
                    return List.of();
                }
                tasks.add(task.get());
            }
        }
        return tasks;
    }

    private static void failOn(PartitionPlan plan, Defect defect) {
        plan.fail(Errors.CORRUPT_MESSAGE);
        switch (defect) {
            case MalformedEnvelope() -> LOGGER.warn("Malformed claim-check envelope topic={} partition={}",
                    plan.topicLabel(), plan.partitionIndex());
            case OversizedEnvelope(long size) ->
                    LOGGER.warn("Envelope originalSize exceeds maxValueBytes topic={} partition={} size={}",
                            plan.topicLabel(), plan.partitionIndex(), size);
        }
    }

    private static Set<PartitionId> partitionIds(FetchResponseData response) {
        return response.responses().stream()
                .flatMap(topic -> topic.partitions().stream()
                        .map(partition -> new PartitionId(
                                topic.topic(), topic.topicId(), partition.partitionIndex())))
                .collect(Collectors.toSet());
    }

    private Optional<DownloadTask> resolveEnvelopeTask(PartitionPlan plan, String topicName, EnvelopeRef ref) {
        var envelope = ref.envelope;
        return switch (resolver.resolveForFetch(topicName, envelope.storageId())) {
            case FetchResolution.UnknownStorageId(var ignored) -> {
                plan.fail(Errors.UNKNOWN_SERVER_ERROR);
                LOGGER.warn("Unknown storage id on fetch topic={} partition={} size={} digestPrefix={}",
                        topicName, plan.partitionIndex(),
                        envelope.originalSize(), ClaimCheckSupport.digestPrefix(envelope.sha256()));
                yield Optional.empty();
            }
            case FetchResolution.TopicNotCovered(var ignoredId, var ignoredTopic) -> {
                plan.fail(Errors.CORRUPT_MESSAGE);
                LOGGER.warn("Storage id does not cover topic on fetch topic={} partition={} size={} digestPrefix={}",
                        topicName, plan.partitionIndex(),
                        envelope.originalSize(), ClaimCheckSupport.digestPrefix(envelope.sha256()));
                yield Optional.empty();
            }
            case FetchResolution.Found(var mapping) -> Optional.of(new DownloadTask(
                    plan,
                    ref.recordIndex,
                    envelope,
                    ClaimCheckSupport.toStorageTarget(mapping, topicName),
                    ClaimCheckSupport.deriveObjectKey(mapping, topicName, envelope.sha256())
            ));
        };
    }

    private CompletionStage<Boolean> downloadOne(DownloadTask task) {
        if (task.plan.isFailed()) {
            return CompletableFuture.completedStage(true);
        }
        return ClaimCheckSupport.safeAsync(
                () -> downloadWithinDeclaredSize(task),
                dispatchExecutor
        ).handle((bytes, throwable) -> {
            if (throwable != null) {
                recordDownloadFailure(task, throwable);
            } else {
                recordDownloadedBytes(task, bytes);
            }
            return true;
        });
    }

    private CompletionStage<byte[]> downloadWithinDeclaredSize(DownloadTask task) {
        return objectStore.get(task.target, task.objectKey, task.envelope.originalSize());
    }

    private void recordDownloadFailure(DownloadTask task, Throwable throwable) {
        var error = mapStoreFailure(throwable);
        task.plan.fail(error);
        LOGGER.warn("Object store download failed topic={} partition={} size={} digestPrefix={} reason={} error={}",
                task.plan.resolvedTopic, task.plan.partitionIndex(),
                task.envelope.originalSize(), ClaimCheckSupport.digestPrefix(task.envelope.sha256()),
                ClaimCheckSupport.failureReason(throwable), error);
    }

    private void recordDownloadedBytes(DownloadTask task, byte[] bytes) {
        if (!matchesEnvelope(bytes, task.envelope)) {
            task.plan.fail(Errors.CORRUPT_MESSAGE);
            LOGGER.warn("Downloaded object failed integrity check topic={} partition={} expectedSize={} actualSize={} digestPrefix={}",
                    task.plan.resolvedTopic, task.plan.partitionIndex(),
                    task.envelope.originalSize(), bytes != null ? bytes.length : -1,
                    ClaimCheckSupport.digestPrefix(task.envelope.sha256()));
            return;
        }
        task.plan.addRestoredValue(task.recordIndex, bytes);
        LOGGER.debug("Restored record value topic={} partition={} size={} digestPrefix={}",
                task.plan.resolvedTopic, task.plan.partitionIndex(),
                bytes.length, ClaimCheckSupport.digestPrefix(task.envelope.sha256()));
    }

    private void applyPlans(List<PartitionPlan> plans, FilterContext context) {
        for (var plan : plans) {
            if (plan.isFailed()) {
                plan.partitionData.setErrorCode(plan.error.code());
                plan.partitionData.setRecords(MemoryRecords.EMPTY);
            } else if (!plan.restoredValues.isEmpty()) {
                var kept = plan.keptRecords();
                long estimatedBytes = (long) kept.sizeInBytes() + plan.restoredBytesTotal;
                var rewritten = RecordValueRewriter.replaceValues(
                        kept, plan.restoredValues, estimatedBytes, context);
                plan.partitionData.setRecords(rewritten);
            } else if (plan.cutOffset != null) {
                plan.partitionData.setRecords(plan.keptRecords());
            }
        }
    }

    private static boolean matchesEnvelope(byte[] bytes, ClaimCheckEnvelope envelope) {
        return bytes != null
                && bytes.length == envelope.originalSize()
                && MessageDigest.isEqual(ClaimCheckSupport.sha256(bytes), envelope.sha256());
    }

    private static Errors mapStoreFailure(Throwable throwable) {
        var cause = ClaimCheckSupport.unwrap(throwable);
        if (cause instanceof ObjectStoreException storeException
                && storeException.reason() == ObjectStoreException.Reason.NOT_FOUND) {
            return Errors.CORRUPT_MESSAGE;
        }
        return Errors.UNKNOWN_SERVER_ERROR;
    }

    private static final class Admission {
        FetchAllowance allowance;
        final List<DownloadTask> tasks = new ArrayList<>();

        Admission(FetchAllowance allowance) {
            this.allowance = allowance;
        }
    }

    private record EnvelopeRef(int recordIndex, ClaimCheckEnvelope envelope) {
    }

    private sealed interface Defect {
    }

    private record MalformedEnvelope() implements Defect {
    }

    private record OversizedEnvelope(long originalSize) implements Defect {
    }

    /**
     * A record batch, identified by its last offset. That offset is in every batch header, while the
     * base offset of a compressed legacy batch is only found by decompressing it.
     */
    private static final class PlannedBatch {
        final long lastOffset;
        final List<EnvelopeRef> envelopes = new ArrayList<>();
        int envelopeCount;
        long declaredBytes;
        Defect defect;

        PlannedBatch(long lastOffset) {
            this.lastOffset = lastOffset;
        }

        void add(EnvelopeRef ref) {
            envelopes.add(ref);
            count(ref.envelope().originalSize());
        }

        void addUnrestorable(long bytes, Defect found) {
            count(bytes);
            if (defect == null) {
                defect = found;
            }
        }

        private void count(long bytes) {
            envelopeCount++;
            declaredBytes += bytes;
        }
    }

    private record DownloadTask(
            PartitionPlan plan,
            int recordIndex,
            ClaimCheckEnvelope envelope,
            StorageTarget target,
            String objectKey
    ) {
    }

    private record PartitionId(String topic, Uuid topicId, int partition) {
    }

    private static final class PartitionPlan {
        final FetchResponseData.FetchableTopicResponse topicResponse;
        final FetchResponseData.PartitionData partitionData;
        final MemoryRecords memoryRecords;
        final SequencedMap<Long, PlannedBatch> batches = new LinkedHashMap<>();
        final Map<Integer, byte[]> restoredValues = new HashMap<>();
        String resolvedTopic;
        boolean awaitsTopicName;
        Errors error;
        long restoredBytesTotal;
        Long cutOffset;
        PlannedBatch latestBatch;

        PartitionPlan(
                FetchResponseData.FetchableTopicResponse topicResponse,
                FetchResponseData.PartitionData partitionData,
                MemoryRecords memoryRecords
        ) {
            this.topicResponse = topicResponse;
            this.partitionData = partitionData;
            this.memoryRecords = memoryRecords;
            this.awaitsTopicName = ClaimCheckSupport.needsTopicNameLookup(
                    topicResponse.topic(), topicResponse.topicId());
            this.resolvedTopic = ClaimCheckSupport.resolveTopicName(
                    topicResponse.topic(), topicResponse.topicId(), TopicNameMapping.EMPTY);
        }

        int partitionIndex() {
            return partitionData.partitionIndex();
        }

        PlannedBatch batchAt(long lastOffset) {
            latestBatch = batches.computeIfAbsent(lastOffset, PlannedBatch::new);
            return latestBatch;
        }

        boolean hasDefectBefore(long batchOffset) {
            return latestBatch != null && latestBatch.defect != null && latestBatch.lastOffset != batchOffset;
        }

        void cutAfter(int takenBatches) {
            batches.values().stream()
                    .skip(takenBatches)
                    .findFirst()
                    .ifPresent(batch -> cutOffset = batch.lastOffset);
        }

        PartitionId id() {
            return new PartitionId(topicResponse.topic(), topicResponse.topicId(), partitionIndex());
        }

        MemoryRecords keptRecords() {
            if (cutOffset == null) {
                return memoryRecords;
            }
            int keptBytes = 0;
            for (var batch : memoryRecords.batches()) {
                if (batch.lastOffset() >= cutOffset) {
                    break;
                }
                keptBytes += batch.sizeInBytes();
            }
            var kept = memoryRecords.buffer();
            kept.limit(kept.position() + keptBytes);
            return MemoryRecords.readableRecords(kept.slice());
        }

        String topicLabel() {
            return ClaimCheckSupport.topicLabel(topicResponse.topic(), topicResponse.topicId());
        }

        boolean isFailed() {
            return error != null;
        }

        boolean requiresProcessing() {
            return !batches.isEmpty();
        }

        void fail(Errors error) {
            this.error = error;
        }

        void addRestoredValue(int recordIndex, byte[] bytes) {
            restoredValues.put(recordIndex, bytes);
            restoredBytesTotal += bytes.length;
        }
    }
}
