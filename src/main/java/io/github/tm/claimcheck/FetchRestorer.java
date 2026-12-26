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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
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
 * consumer fetches the rest again. Partitions that received no restored batch are served first in
 * the next response on this connection, so none waits for good behind the others (ADR 0012).
 */
final class FetchRestorer {

    private static final Logger LOGGER = LoggerFactory.getLogger(FetchRestorer.class);
    private static final int MAX_ABSENT_WAITING_PARTITIONS = 1000;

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
        var plans = scanResponse(response);
        if (plans.isEmpty()) {
            return context.forwardResponse(header, response);
        }

        var neededTopicIds = collectUnresolvedTopicIds(plans);
        if (neededTopicIds.isEmpty()) {
            return processPlans(header, response, plans, TopicNameMapping.EMPTY, context);
        }
        return context.topicNames(neededTopicIds)
                .thenCompose(topicNames -> processPlans(header, response, plans, topicNames, context));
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
            if (!plan.isFailed()) {
                inspectRecord(record.value(), index, batch.baseOffset(), plan);
            }
        });
        return plan.requiresProcessing() ? Optional.of(plan) : Optional.empty();
    }

    private void inspectRecord(ByteBuffer valueBuf, int recordIndex, long batchOffset, PartitionPlan plan) {
        Optional<ClaimCheckEnvelope> decoded;
        try {
            decoded = envelopeCodec.decodeBuffer(valueBuf);
        } catch (InvalidEnvelopeException e) {
            plan.fail(Errors.CORRUPT_MESSAGE);
            LOGGER.warn("Malformed claim-check envelope topic={} partition={}",
                    plan.topicLabel(), plan.partitionIndex());
            return;
        }
        if (decoded.isEmpty()) {
            return;
        }

        var envelope = decoded.get();
        if (envelope.originalSize() > maxValueBytes) {
            plan.fail(Errors.CORRUPT_MESSAGE);
            LOGGER.warn("Envelope originalSize exceeds maxValueBytes topic={} partition={} size={}",
                    plan.topicLabel(), plan.partitionIndex(), envelope.originalSize());
            return;
        }
        plan.envelopes.add(new EnvelopeRef(recordIndex, batchOffset, envelope));
    }

    private CompletionStage<ResponseFilterResult> processPlans(
            ResponseHeaderData header,
            FetchResponseData response,
            List<PartitionPlan> plans,
            TopicNameMapping topicNames,
            FilterContext context
    ) {
        resolveDownloads(plans, topicNames);
        waitingPartitions.noteResponse(partitionIds(response));
        var downloadTasks = admitDownloads(plans);
        if (downloadTasks.isEmpty()) {
            applyPlans(plans, context);
            return context.forwardResponse(header, response);
        }
        return ClaimCheckSupport.runSequentially(downloadTasks, this::downloadOne)
                .thenApply(ignored -> {
                    applyPlans(plans, context);
                    return context.responseFilterResultBuilder().forward(header, response).build();
                });
    }

    private void resolveDownloads(List<PartitionPlan> plans, TopicNameMapping topicNames) {
        for (var plan : plans) {
            if (!plan.isFailed()) {
                resolvePartitionDownloads(plan, topicNames);
            }
        }
    }

    private void resolvePartitionDownloads(PartitionPlan plan, TopicNameMapping topicNames) {
        var topicName = ClaimCheckSupport.resolveTopicName(
                plan.topicResponse.topic(), plan.topicResponse.topicId(), topicNames);
        if (topicName == null) {
            plan.fail(Errors.UNKNOWN_SERVER_ERROR);
            LOGGER.warn("Failed to resolve topicId on fetch partition={}", plan.partitionIndex());
            return;
        }
        plan.resolvedTopic = topicName;

        for (var ref : plan.envelopes) {
            var task = resolveEnvelopeTask(plan, topicName, ref);
            if (task.isEmpty()) {
                return;
            }
            plan.downloads.add(task.get());
        }
    }

    private List<DownloadTask> admitDownloads(List<PartitionPlan> plans) {
        var allowance = new FetchAllowance(fetchLimits);
        var admitted = new ArrayList<DownloadTask>();
        for (var plan : waitingPartitions.longestWaitingFirst(plans, PartitionPlan::id)) {
            if (plan.isFailed()) {
                waitingPartitions.stopWaiting(plan.id());
                continue;
            }
            int admittedBefore = admitted.size();
            admitBatches(plan, allowance, admitted);
            if (admitted.size() == admittedBefore) {
                waitingPartitions.startWaiting(plan.id());
            } else {
                waitingPartitions.stopWaiting(plan.id());
            }
        }
        return admitted;
    }

    private static Set<PartitionId> partitionIds(FetchResponseData response) {
        return response.responses().stream()
                .flatMap(topic -> topic.partitions().stream()
                        .map(partition -> new PartitionId(
                                topic.topic(), topic.topicId(), partition.partitionIndex())))
                .collect(Collectors.toSet());
    }

    private static void admitBatches(PartitionPlan plan, FetchAllowance allowance, List<DownloadTask> admitted) {
        var batches = plan.downloads.stream()
                .collect(Collectors.groupingBy(DownloadTask::batchOffset, LinkedHashMap::new, Collectors.toList()));
        for (var batch : batches.entrySet()) {
            var tasks = batch.getValue();
            long declaredBytes = tasks.stream().mapToLong(task -> task.envelope().originalSize()).sum();
            if (!allowance.tryTake(declaredBytes, tasks.size())) {
                plan.cutOffset = batch.getKey();
                return;
            }
            admitted.addAll(tasks);
        }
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
                    ref.batchOffset,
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

    private static Set<Uuid> collectUnresolvedTopicIds(List<PartitionPlan> plans) {
        var ids = new LinkedHashSet<Uuid>();
        for (var plan : plans) {
            if (!plan.isFailed()
                    && ClaimCheckSupport.needsTopicNameLookup(plan.topicResponse.topic(), plan.topicResponse.topicId())) {
                ids.add(plan.topicResponse.topicId());
            }
        }
        return ids;
    }

    private record EnvelopeRef(int recordIndex, long batchOffset, ClaimCheckEnvelope envelope) {
    }

    private record DownloadTask(
            PartitionPlan plan,
            int recordIndex,
            long batchOffset,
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
        final List<EnvelopeRef> envelopes = new ArrayList<>();
        final List<DownloadTask> downloads = new ArrayList<>();
        final Map<Integer, byte[]> restoredValues = new HashMap<>();
        String resolvedTopic;
        Errors error;
        long restoredBytesTotal;
        Long cutOffset;

        PartitionPlan(
                FetchResponseData.FetchableTopicResponse topicResponse,
                FetchResponseData.PartitionData partitionData,
                MemoryRecords memoryRecords
        ) {
            this.topicResponse = topicResponse;
            this.partitionData = partitionData;
            this.memoryRecords = memoryRecords;
        }

        int partitionIndex() {
            return partitionData.partitionIndex();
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
                if (batch.baseOffset() >= cutOffset) {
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
            return isFailed() || !envelopes.isEmpty();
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
