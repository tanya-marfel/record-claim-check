/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.transform.RecordStream;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.ProduceResolution;
import io.github.tm.claimcheck.mapping.StorageMapping;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Handles the produce side of the claim-check filter: plans uploads per partition,
 * enforces {@code maxValueBytes} and {@code thresholdBytes}, uploads asynchronously,
 * rewrites record batches with {@code KRC1} envelopes, or fails closed per ADR 0004.
 */
final class ProduceOffloader {

    private static final Logger LOGGER = LoggerFactory.getLogger(ProduceOffloader.class);

    private final StorageResolver resolver;
    private final ObjectStore objectStore;
    private final EnvelopeCodec envelopeCodec;
    private final long defaultThresholdBytes;
    private final long maxValueBytes;
    private final FilterDispatchExecutor dispatchExecutor;

    ProduceOffloader(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes,
            FilterDispatchExecutor dispatchExecutor
    ) {
        this.resolver = resolver;
        this.objectStore = objectStore;
        this.envelopeCodec = envelopeCodec;
        this.defaultThresholdBytes = defaultThresholdBytes;
        this.maxValueBytes = maxValueBytes;
        this.dispatchExecutor = dispatchExecutor;
    }

    CompletionStage<RequestFilterResult> offload(
            RequestHeaderData header,
            ProduceRequestData request,
            FilterContext context
    ) {
        Set<Uuid> unresolvedTopicIds = collectUnresolvedTopicIds(request);
        if (unresolvedTopicIds.isEmpty()) {
            return process(header, request, TopicNameMapping.EMPTY, context);
        }
        return context.topicNames(unresolvedTopicIds)
                .thenCompose(topicNames -> process(header, request, topicNames, context));
    }

    private CompletionStage<RequestFilterResult> process(
            RequestHeaderData header,
            ProduceRequestData request,
            TopicNameMapping topicNames,
            FilterContext context
    ) {
        RequestPlan plan = buildRequestPlan(request, topicNames);
        if (plan.hasErrors()) {
            return CompletableFuture.completedStage(buildFailureResult(header, request, plan.partitionErrors, context));
        }
        if (plan.uploadTasks.isEmpty()) {
            return context.forwardRequest(header, request);
        }
        return ClaimCheckSupport.runSequentially(plan.uploadTasks, task -> uploadOne(task, plan.partitionErrors))
                .thenApply(ignored -> finishProduce(header, request, plan, context));
    }

    private RequestPlan buildRequestPlan(ProduceRequestData request, TopicNameMapping topicNames) {
        var plan = new RequestPlan();
        for (ProduceRequestData.TopicProduceData topicData : request.topicData()) {
            planTopic(topicData, topicNames, plan);
        }
        return plan;
    }

    private void planTopic(
            ProduceRequestData.TopicProduceData topicData,
            TopicNameMapping topicNames,
            RequestPlan requestPlan
    ) {
        String topicName = ClaimCheckSupport.resolveTopicName(topicData.name(), topicData.topicId(), topicNames);
        if (topicName == null) {
            failAllPartitions(topicData, Errors.REQUEST_TIMED_OUT, requestPlan.partitionErrors);
            LOGGER.warn("Failed to resolve topicId on produce; failing affected partitions");
            return;
        }

        switch (resolver.resolveForProduce(topicName)) {
            case ProduceResolution.Unmapped() -> {
                // Topic has no active mapping; pass through unchanged.
            }
            case ProduceResolution.Conflict(var ignored) -> {
                failAllPartitions(topicData, Errors.REQUEST_TIMED_OUT, requestPlan.partitionErrors);
                LOGGER.warn("Conflicting active mappings for topic={}; failing produce", topicName);
            }
            case ProduceResolution.Found(StorageMapping mapping) ->
                    planMappedTopic(topicData, topicName, mapping, requestPlan);
        }
    }

    private void planMappedTopic(
            ProduceRequestData.TopicProduceData topicData,
            String topicName,
            StorageMapping mapping,
            RequestPlan requestPlan
    ) {
        long effectiveThreshold = mapping.thresholdBytes() != null
                ? mapping.thresholdBytes()
                : defaultThresholdBytes;
        var topic = new MappedTopic(
                topicData, topicName, mapping, ClaimCheckSupport.toStorageTarget(mapping, topicName), effectiveThreshold);

        for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
            ClaimCheckSupport.nonEmptyMemoryRecords(partitionData.records()).ifPresent(memoryRecords ->
                    planPartition(topic, partitionData, memoryRecords, requestPlan));
        }
    }

    private void planPartition(
            MappedTopic topic,
            ProduceRequestData.PartitionProduceData partitionData,
            MemoryRecords memoryRecords,
            RequestPlan requestPlan
    ) {
        var plan = new PartitionPlan(
                topic.topicName(), PartitionKey.of(topic.topicData(), partitionData), partitionData, memoryRecords);
        RecordStream.ofRecordsWithIndex(memoryRecords).forEachRecord((batch, record, index) -> {
            if (!plan.isFailed()) {
                inspectRecord(topic, plan, index, record.value());
            }
        });
        requestPlan.addPartition(plan);
    }

    private void inspectRecord(MappedTopic topic, PartitionPlan plan, int recordIndex, ByteBuffer valueBuf) {
        if (valueBuf == null) {
            return;
        }
        int size = valueBuf.remaining();
        if (size == 0) {
            return;
        }
        if (size > maxValueBytes) {
            plan.fail(Errors.MESSAGE_TOO_LARGE);
            LOGGER.warn("Rejecting produce record exceeding maxValueBytes topic={} partition={} size={}",
                    plan.topic, plan.partitionIndex(), size);
            return;
        }
        if (size <= topic.effectiveThreshold()) {
            return;
        }

        byte[] valueBytes = ClaimCheckSupport.copyBytes(valueBuf);
        byte[] digest = ClaimCheckSupport.sha256(valueBytes);
        byte[] encodedEnvelope = envelopeCodec.encode(new ClaimCheckEnvelope(size, digest, topic.mapping().name()));
        String objectKey = ClaimCheckSupport.deriveObjectKey(topic.mapping(), plan.topic, digest);
        plan.uploads.add(new UploadTask(plan, recordIndex, topic.target(), objectKey, valueBytes, encodedEnvelope, digest));
    }

    private CompletionStage<Boolean> uploadOne(UploadTask task, Map<PartitionKey, Errors> partitionErrors) {
        return ClaimCheckSupport.safeAsync(
                () -> objectStore.put(task.target, task.objectKey, task.valueBytes),
                dispatchExecutor
        ).handle((unused, throwable) -> {
            if (throwable != null) {
                partitionErrors.put(task.plan.partitionKey, Errors.REQUEST_TIMED_OUT);
                LOGGER.warn("Object store upload failed topic={} partition={} size={} digestPrefix={} reason={}",
                        task.plan.topic, task.plan.partitionIndex(), task.valueBytes.length,
                        ClaimCheckSupport.digestPrefix(task.digest), ClaimCheckSupport.failureReason(throwable));
                return false;
            }
            task.plan.replacements.put(task.recordIndex, task.encodedEnvelope);
            LOGGER.debug("Offloaded record value topic={} partition={} size={} digestPrefix={}",
                    task.plan.topic, task.plan.partitionIndex(), task.valueBytes.length,
                    ClaimCheckSupport.digestPrefix(task.digest));
            return true;
        });
    }

    private RequestFilterResult finishProduce(
            RequestHeaderData header,
            ProduceRequestData request,
            RequestPlan plan,
            FilterContext context
    ) {
        if (plan.hasErrors()) {
            return buildFailureResult(header, request, plan.partitionErrors, context);
        }
        for (PartitionPlan partitionPlan : plan.partitionPlans) {
            MemoryRecords rewritten = RecordValueRewriter.replaceValues(
                    partitionPlan.memoryRecords,
                    partitionPlan.replacements,
                    partitionPlan.memoryRecords.sizeInBytes(),
                    context
            );
            partitionPlan.partitionData.setRecords(rewritten);
        }
        return context.requestFilterResultBuilder().forward(header, request).build();
    }

    private RequestFilterResult buildFailureResult(
            RequestHeaderData header,
            ProduceRequestData request,
            Map<PartitionKey, Errors> partitionErrors,
            FilterContext context
    ) {
        if (request.acks() == 0) {
            LOGGER.warn("Closing connection after acks=0 produce failure");
            return context.requestFilterResultBuilder().withCloseConnection().build();
        }
        var responseHeader = new ResponseHeaderData().setCorrelationId(header.correlationId());
        return context.requestFilterResultBuilder()
                .shortCircuitResponse(responseHeader, buildErrorResponse(request, partitionErrors))
                .build();
    }

    private static ProduceResponseData buildErrorResponse(
            ProduceRequestData request,
            Map<PartitionKey, Errors> partitionErrors
    ) {
        var response = new ProduceResponseData();
        for (ProduceRequestData.TopicProduceData topicData : request.topicData()) {
            var topicResponse = new ProduceResponseData.TopicProduceResponse()
                    .setName(topicData.name())
                    .setTopicId(topicData.topicId());
            for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
                Errors error = partitionErrors.getOrDefault(
                        PartitionKey.of(topicData, partitionData),
                        Errors.REQUEST_TIMED_OUT
                );
                topicResponse.partitionResponses().add(
                        new ProduceResponseData.PartitionProduceResponse()
                                .setIndex(partitionData.index())
                                .setErrorCode(error.code())
                                .setBaseOffset(-1L)
                                .setLogAppendTimeMs(-1L)
                                .setLogStartOffset(-1L)
                );
            }
            response.responses().add(topicResponse);
        }
        return response;
    }

    private static Set<Uuid> collectUnresolvedTopicIds(ProduceRequestData request) {
        Set<Uuid> ids = new LinkedHashSet<>();
        for (ProduceRequestData.TopicProduceData topicData : request.topicData()) {
            if (ClaimCheckSupport.needsTopicNameLookup(topicData.name(), topicData.topicId())) {
                ids.add(topicData.topicId());
            }
        }
        return ids;
    }

    private static void failAllPartitions(
            ProduceRequestData.TopicProduceData topicData,
            Errors error,
            Map<PartitionKey, Errors> partitionErrors
    ) {
        for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
            partitionErrors.put(PartitionKey.of(topicData, partitionData), error);
        }
    }

    private record MappedTopic(
            ProduceRequestData.TopicProduceData topicData,
            String topicName,
            StorageMapping mapping,
            StorageTarget target,
            long effectiveThreshold
    ) {
    }

    private static final class RequestPlan {
        final Map<PartitionKey, Errors> partitionErrors = new HashMap<>();
        final List<PartitionPlan> partitionPlans = new ArrayList<>();
        final List<UploadTask> uploadTasks = new ArrayList<>();

        boolean hasErrors() {
            return !partitionErrors.isEmpty();
        }

        void addPartition(PartitionPlan plan) {
            if (plan.isFailed()) {
                partitionErrors.put(plan.partitionKey, plan.error);
            } else if (!plan.uploads.isEmpty()) {
                partitionPlans.add(plan);
                uploadTasks.addAll(plan.uploads);
            }
        }
    }

    private record PartitionKey(String topicName, Uuid topicId, int partition) {
        static PartitionKey of(
                ProduceRequestData.TopicProduceData topicData,
                ProduceRequestData.PartitionProduceData partitionData
        ) {
            return new PartitionKey(topicData.name(), topicData.topicId(), partitionData.index());
        }
    }

    private static final class PartitionPlan {
        final String topic;
        final PartitionKey partitionKey;
        final ProduceRequestData.PartitionProduceData partitionData;
        final MemoryRecords memoryRecords;
        final List<UploadTask> uploads = new ArrayList<>();
        final Map<Integer, byte[]> replacements = new HashMap<>();
        Errors error;

        PartitionPlan(
                String topic,
                PartitionKey partitionKey,
                ProduceRequestData.PartitionProduceData partitionData,
                MemoryRecords memoryRecords
        ) {
            this.topic = topic;
            this.partitionKey = partitionKey;
            this.partitionData = partitionData;
            this.memoryRecords = memoryRecords;
        }

        int partitionIndex() {
            return partitionData.index();
        }

        boolean isFailed() {
            return error != null;
        }

        void fail(Errors error) {
            this.error = error;
        }
    }

    private record UploadTask(
            PartitionPlan plan,
            int recordIndex,
            StorageTarget target,
            String objectKey,
            byte[] valueBytes,
            byte[] encodedEnvelope,
            byte[] digest
    ) {
    }
}
