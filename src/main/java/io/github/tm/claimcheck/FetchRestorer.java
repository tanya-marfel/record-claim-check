/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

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

import io.github.tm.claimcheck.ClaimCheckMetrics.CutCause;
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
 * consumer fetches the rest again. A response waits for at most one topic name lookup, so a partition
 * that needs a name it did not look up is cut before its first batch with an envelope. An envelope
 * that cannot be restored fails its partition only when its batch is within the limits, so the batches
 * before a cut still reach the consumer. A partition cut without any restored batch is served first
 * in the next response on this connection, so none waits for good behind the others (ADR 0012).
 *
 * <p>Planning keeps only the envelope count and declared size of each batch, and reads a partition no
 * further than the first batch that could never be admitted. References are decoded again for the
 * batches that are admitted, so the references held while downloads run do not grow with the
 * envelopes beyond a cut.
 *
 * <p>The downloads of a response also share {@link ClaimCheckFilter#STORE_TIME_BUDGET}. When it
 * runs out, each partition is cut before its first batch that was not restored in full. The first
 * batch that the response takes, which can belong to a later partition of it, fails its partition
 * instead if nothing comes before it, because an empty result would hide a batch that never fits.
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
    private final LongSupplier nanoTime;
    private final ClaimCheckMetrics metrics;
    private final WaitingTurns<PartitionId> waitingPartitions = new WaitingTurns<>(MAX_ABSENT_WAITING_PARTITIONS);

    FetchRestorer(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long maxValueBytes,
            FetchLimits fetchLimits,
            FilterDispatchExecutor dispatchExecutor,
            LongSupplier nanoTime,
            ClaimCheckMetrics metrics
    ) {
        this.resolver = resolver;
        this.objectStore = objectStore;
        this.envelopeCodec = envelopeCodec;
        this.maxValueBytes = maxValueBytes;
        this.fetchLimits = fetchLimits;
        this.dispatchExecutor = dispatchExecutor;
        this.nanoTime = nanoTime;
        this.metrics = metrics;
    }

    CompletionStage<ResponseFilterResult> restore(
            ResponseHeaderData header,
            FetchResponseData response,
            FilterContext context
    ) {
        var deadline = Deadline.after(ClaimCheckFilter.STORE_TIME_BUDGET, nanoTime);
        if (!waitingPartitions.isEmpty()) {
            waitingPartitions.noteResponse(partitionIds(response));
        }
        var scanned = scanResponse(response);
        if (scanned.isEmpty()) {
            return context.forwardResponse(header, response);
        }
        var plans = waitingPartitions.longestWaitingFirst(scanned, PartitionPlan::id);
        return lookUpTopicNames(plans, deadline, context)
                .thenCompose(ignored -> download(header, response, plans, admit(plans), deadline, context));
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
        var plan = new PartitionPlan(topicResponse, partitionData, memoryRecords, new FetchAllowance(fetchLimits));
        RecordStream.ofRecordsWithIndex(memoryRecords).forEachRecord((batch, record, index) -> {
            if (!plan.isPastWhatCanBeAdmitted(batch.lastOffset())) {
                inspectRecord(record.value(), batch.lastOffset(), plan);
            }
        });
        return plan.requiresProcessing() ? Optional.of(plan) : Optional.empty();
    }

    private void inspectRecord(ByteBuffer valueBuf, long batchOffset, PartitionPlan plan) {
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
        plan.batchAt(batchOffset).count(envelope.originalSize());
    }

    /**
     * Looks up, in one call, the names of the partitions that would download if every partition
     * before them succeeds.
     */
    private CompletionStage<Void> lookUpTopicNames(
            List<PartitionPlan> plans, Deadline deadline, FilterContext context) {
        var topicIds = topicIdsThatWouldDownload(plans);
        if (topicIds.isEmpty()) {
            return CompletableFuture.completedStage(null);
        }
        return TopicNameLookup.within(deadline, topicIds, context, dispatchExecutor)
                .thenAccept(topicNames -> resolveTopicNames(plans, topicIds, topicNames));
    }

    private Set<Uuid> topicIdsThatWouldDownload(List<PartitionPlan> plans) {
        var ids = new LinkedHashSet<Uuid>();
        var allowance = new FetchAllowance(fetchLimits);
        for (var plan : plans) {
            var allowanceWithPlan = new FetchAllowance(allowance);
            if (wouldDownload(plan, allowanceWithPlan)) {
                allowance = allowanceWithPlan;
                if (plan.awaitsTopicName) {
                    ids.add(plan.topicResponse.topicId());
                }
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

    private List<DownloadTask> admit(List<PartitionPlan> plans) {
        var tasks = new ArrayList<DownloadTask>();
        var allowance = new FetchAllowance(fetchLimits);
        for (var plan : plans) {
            var allowanceWithPlan = new FetchAllowance(allowance);
            var planTasks = admitBatches(plan, allowanceWithPlan);
            if (!planTasks.isEmpty()) {
                allowance = allowanceWithPlan;
                tasks.addAll(planTasks);
            }
        }
        return tasks;
    }

    private CompletionStage<ResponseFilterResult> download(
            ResponseHeaderData header,
            FetchResponseData response,
            List<PartitionPlan> plans,
            List<DownloadTask> tasks,
            Deadline deadline,
            FilterContext context
    ) {
        if (tasks.isEmpty()) {
            plans.forEach(PartitionPlan::cutBeforeFirstUnrestoredBatch);
            takeTurnsAndApply(plans, context);
            return context.forwardResponse(header, response);
        }
        return BoundedRun.over(tasks, ClaimCheckFilter.MAX_CONCURRENT_STORE_CALLS,
                        task -> downloadOne(task, deadline))
                .thenApply(ignored -> {
                    reportDownloadsThatRanOutOfTime(tasks);
                    plans.forEach(PartitionPlan::cutBeforeFirstUnrestoredBatch);
                    failAFirstBatchThatRanOutOfTime(tasks.getFirst().plan);
                    takeTurnsAndApply(plans, context);
                    return context.responseFilterResultBuilder().forward(header, response).build();
                });
    }

    private void reportDownloadsThatRanOutOfTime(List<DownloadTask> tasks) {
        long leftOut = tasks.stream().filter(DownloadTask::isLeftOut).count();
        if (leftOut > 0) {
            metrics.fetchDownloadsTimedOut(leftOut);
            LOGGER.warn("Fetch response ran out of time downloads={} notRestored={}", tasks.size(), leftOut);
        }
    }

    private void failAFirstBatchThatRanOutOfTime(PartitionPlan first) {
        if (!first.isFailed() && first.keptRecords().sizeInBytes() == 0) {
            first.fail(Errors.UNKNOWN_SERVER_ERROR);
            LOGGER.warn("First batch of a fetch response was not restored in time topic={} partition={}",
                    first.resolvedTopic, first.partitionIndex());
        }
    }

    private void takeTurnsAndApply(List<PartitionPlan> plans, FilterContext context) {
        plans.forEach(this::takeTurn);
        applyPlans(plans, context);
    }

    private void takeTurn(PartitionPlan plan) {
        if (plan.isFailed() || plan.restoresItsFirstBatch()) {
            waitingPartitions.stopWaiting(plan.id());
        } else {
            waitingPartitions.startWaiting(plan.id());
        }
    }

    /**
     * An earlier failure can let a partition download whose topic name was not looked up. It is cut
     * before its first batch with an envelope, so it is served first in the next response.
     */
    private List<DownloadTask> admitBatches(PartitionPlan plan, FetchAllowance allowance) {
        var admitted = batchesWithin(plan, allowance);
        if (admitted.isEmpty() || plan.awaitsTopicName && admitted.getLast().defect == null) {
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
        for (var batch : plan.batches) {
            if (!allowance.tryTake(batch.declaredBytes, batch.envelopeCount)) {
                break;
            }
            taken.add(batch);
        }
        return taken;
    }

    private List<DownloadTask> resolveBatches(PartitionPlan plan, List<PlannedBatch> batches) {
        var envelopes = envelopesUpTo(plan, batches.getLast().lastOffset);
        var tasks = new ArrayList<DownloadTask>();
        for (var batch : batches) {
            for (var ref : envelopes.get(batch.lastOffset)) {
                var task = resolveEnvelopeTask(plan, plan.resolvedTopic, ref);
                if (task.isEmpty()) {
                    return List.of();
                }
                tasks.add(task.get());
            }
        }
        batches.forEach(batch -> batch.envelopes = envelopes.get(batch.lastOffset));
        plan.admittedBatches = batches.size();
        return tasks;
    }

    private Map<Long, List<EnvelopeRef>> envelopesUpTo(PartitionPlan plan, long lastOffset) {
        var envelopes = new HashMap<Long, List<EnvelopeRef>>();
        RecordStream.ofRecordsWithIndex(plan.recordsBefore(lastOffset + 1)).forEachRecord((batch, record, index) ->
                envelopeCodec.decodeBuffer(record.value()).ifPresent(envelope -> envelopes
                        .computeIfAbsent(batch.lastOffset(), ignored -> new ArrayList<>())
                        .add(new EnvelopeRef(index, envelope))));
        return envelopes;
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

    private CompletionStage<Boolean> downloadOne(DownloadTask task, Deadline deadline) {
        if (task.plan.isFailed() || deadline.hasPassed()) {
            return CompletableFuture.completedStage(true);
        }
        var timeLeft = deadline.timeLeft();
        return ClaimCheckSupport.safeAsync(
                () -> downloadWithinDeclaredSize(task, timeLeft),
                dispatchExecutor
        ).handle((bytes, throwable) -> {
            if (throwable == null) {
                recordDownloadedBytes(task, bytes);
            } else if (!ranOutOfTime(throwable, deadline)) {
                recordDownloadFailure(task, throwable);
            }
            return true;
        });
    }

    private static boolean ranOutOfTime(Throwable throwable, Deadline deadline) {
        return deadline.hasPassed()
                && ClaimCheckSupport.unwrap(throwable) instanceof ObjectStoreException storeException
                && storeException.reason() == ObjectStoreException.Reason.TIMEOUT;
    }

    private CompletionStage<byte[]> downloadWithinDeclaredSize(DownloadTask task, Duration timeout) {
        return objectStore.get(task.target, task.objectKey, task.envelope.originalSize(), timeout);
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
            countFailureOrCut(plan);
            if (plan.isFailed()) {
                plan.partitionData.setErrorCode(plan.error.code());
                plan.partitionData.setRecords(MemoryRecords.EMPTY);
            } else if (!plan.restoredValues.isEmpty()) {
                var kept = plan.keptRecords();
                long estimatedBytes = kept.sizeInBytes() + plan.restoredBytes();
                var rewritten = RecordValueRewriter.replaceValues(
                        kept, plan.restoredValues, estimatedBytes, context);
                plan.partitionData.setRecords(rewritten);
            } else if (plan.cutOffset != null) {
                plan.partitionData.setRecords(plan.keptRecords());
            }
        }
    }

    private void countFailureOrCut(PartitionPlan plan) {
        if (plan.isFailed()) {
            metrics.fetchPartitionFailed(plan.error);
        } else if (plan.cutOffset != null) {
            metrics.fetchPartitionCut(plan.cutCause);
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
        List<EnvelopeRef> envelopes = List.of();
        int envelopeCount;
        long declaredBytes;
        Defect defect;

        PlannedBatch(long lastOffset) {
            this.lastOffset = lastOffset;
        }

        void addUnrestorable(long bytes, Defect found) {
            count(bytes);
            if (defect == null) {
                defect = found;
            }
        }

        void count(long bytes) {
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
        boolean isLeftOut() {
            return !plan.isFailed() && !plan.restoredValues.containsKey(recordIndex);
        }
    }

    private record PartitionId(String topic, Uuid topicId, int partition) {
    }

    private static final class PartitionPlan {
        final FetchResponseData.FetchableTopicResponse topicResponse;
        final FetchResponseData.PartitionData partitionData;
        final MemoryRecords memoryRecords;
        final List<PlannedBatch> batches = new ArrayList<>();
        final FetchAllowance wholeAllowance;
        final Map<Integer, byte[]> restoredValues = new HashMap<>();
        String resolvedTopic;
        boolean awaitsTopicName;
        Errors error;
        Long cutOffset;
        CutCause cutCause;
        int admittedBatches;

        PartitionPlan(
                FetchResponseData.FetchableTopicResponse topicResponse,
                FetchResponseData.PartitionData partitionData,
                MemoryRecords memoryRecords,
                FetchAllowance wholeAllowance
        ) {
            this.wholeAllowance = wholeAllowance;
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
            if (batches.isEmpty()) {
                batches.add(new PlannedBatch(lastOffset));
            } else if (batches.getLast().lastOffset != lastOffset) {
                wholeAllowance.tryTake(batches.getLast().declaredBytes, batches.getLast().envelopeCount);
                batches.add(new PlannedBatch(lastOffset));
            }
            return batches.getLast();
        }

        /**
         * A defect ends the partition, and so does a batch that would not fit even if this partition
         * had the whole allowance: no later batch can be admitted, whatever the other partitions take.
         */
        boolean isPastWhatCanBeAdmitted(long batchOffset) {
            if (batches.isEmpty()) {
                return false;
            }
            var latest = batches.getLast();
            return latest.lastOffset != batchOffset
                    && (latest.defect != null
                            || !wholeAllowance.allows(latest.declaredBytes, latest.envelopeCount));
        }

        void cutBeforeFirstUnrestoredBatch() {
            var leftOut = batches.stream()
                    .dropWhile(this::isRestored)
                    .toList();
            if (leftOut.isEmpty()) {
                return;
            }
            cutOffset = leftOut.getFirst().lastOffset;
            boolean leftOutAnAdmittedBatch = batches.size() - leftOut.size() < admittedBatches;
            cutCause = leftOutAnAdmittedBatch ? CutCause.TIME_LIMIT : CutCause.FETCH_LIMIT;
            leftOut.forEach(this::discardRestoredValues);
        }

        private void discardRestoredValues(PlannedBatch batch) {
            batch.envelopes.forEach(ref -> restoredValues.remove(ref.recordIndex()));
        }

        boolean restoresItsFirstBatch() {
            return isRestored(batches.getFirst());
        }

        private boolean isRestored(PlannedBatch batch) {
            var restored = batch.envelopes.stream()
                    .filter(ref -> restoredValues.containsKey(ref.recordIndex()))
                    .count();
            return restored == batch.envelopeCount;
        }

        PartitionId id() {
            return new PartitionId(topicResponse.topic(), topicResponse.topicId(), partitionIndex());
        }

        MemoryRecords keptRecords() {
            return cutOffset == null ? memoryRecords : recordsBefore(cutOffset);
        }

        MemoryRecords recordsBefore(long offset) {
            int keptBytes = 0;
            for (var batch : memoryRecords.batches()) {
                if (batch.lastOffset() >= offset) {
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
            if (this.error != Errors.CORRUPT_MESSAGE) {
                this.error = error;
            }
        }

        void addRestoredValue(int recordIndex, byte[] bytes) {
            restoredValues.put(recordIndex, bytes);
        }

        long restoredBytes() {
            return restoredValues.values().stream()
                    .mapToLong(value -> value.length)
                    .sum();
        }
    }
}
