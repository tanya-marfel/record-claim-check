/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.message.FetchResponseData;
import io.kroxylicious.kafka.common.message.ProduceRequestData;
import io.kroxylicious.kafka.common.message.ProduceResponseData;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.message.ResponseHeaderData;
import io.kroxylicious.kafka.common.protocol.Errors;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;
import io.kroxylicious.kafka.common.record.internal.Records;
import io.kroxylicious.kafka.transform.RecordStream;
import io.kroxylicious.kafka.transform.RecordTransform;
import io.kroxylicious.proxy.filter.FetchResponseFilter;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.ProduceRequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.filter.ResponseFilterResult;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.envelope.InvalidEnvelopeException;
import io.github.tm.claimcheck.mapping.FetchResolution;
import io.github.tm.claimcheck.mapping.ProduceResolution;
import io.github.tm.claimcheck.mapping.StorageMapping;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreFailureKind;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Non-blocking Kroxylicious claim-check filter implementing {@link ProduceRequestFilter}
 * and {@link FetchResponseFilter} (ADRs 0001-0010).
 */
public final class ClaimCheckFilter implements ProduceRequestFilter, FetchResponseFilter {

    private static final Logger LOGGER = LoggerFactory.getLogger(ClaimCheckFilter.class);
    private static final HexFormat LOWER_HEX = HexFormat.of();
    private static final byte[] ENVELOPE_MAGIC = { 'K', 'R', 'C', '1' };

    private final StorageResolver resolver;
    private final ObjectStore objectStore;
    private final EnvelopeCodec envelopeCodec;
    private final long defaultThresholdBytes;
    private final long maxValueBytes;
    private final FilterDispatchExecutor dispatchExecutor;

    public ClaimCheckFilter(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes,
            FilterDispatchExecutor dispatchExecutor
    ) {
        this.resolver = Objects.requireNonNull(resolver, "resolver");
        this.objectStore = Objects.requireNonNull(objectStore, "objectStore");
        this.envelopeCodec = Objects.requireNonNull(envelopeCodec, "envelopeCodec");
        if (defaultThresholdBytes <= 0) {
            throw new IllegalArgumentException("defaultThresholdBytes must be positive");
        }
        if (maxValueBytes < defaultThresholdBytes || maxValueBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("maxValueBytes must be between defaultThresholdBytes and Integer.MAX_VALUE");
        }
        this.defaultThresholdBytes = defaultThresholdBytes;
        this.maxValueBytes = maxValueBytes;
        this.dispatchExecutor = dispatchExecutor;
    }

    @Override
    public CompletionStage<RequestFilterResult> onProduceRequest(
            short apiVersion,
            RequestHeaderData header,
            ProduceRequestData request,
            FilterContext context
    ) {
        Set<Uuid> unresolvedTopicIds = collectUnresolvedProduceTopicIds(request);
        if (!unresolvedTopicIds.isEmpty()) {
            return context.topicNames(unresolvedTopicIds)
                    .thenCompose(mapping -> handleProduceRequest(header, request, mapping, context));
        }
        return handleProduceRequest(header, request, TopicNameMapping.EMPTY, context);
    }

    @Override
    public CompletionStage<ResponseFilterResult> onFetchResponse(
            short apiVersion,
            ResponseHeaderData header,
            FetchResponseData response,
            FilterContext context
    ) {
        List<FetchPartitionPlan> plans = new ArrayList<>();
        Set<Uuid> neededTopicIds = new LinkedHashSet<>();

        for (FetchResponseData.FetchableTopicResponse topicResponse : response.responses()) {
            for (FetchResponseData.PartitionData partitionData : topicResponse.partitions()) {
                if (partitionData.errorCode() != Errors.NONE.code()) {
                    continue;
                }
                Records records = (Records) partitionData.records();
                if (!(records instanceof MemoryRecords memoryRecords) || memoryRecords.sizeInBytes() == 0) {
                    continue;
                }

                FetchPartitionPlan plan = scanFetchPartition(topicResponse, partitionData, memoryRecords);
                if (plan != null) {
                    plans.add(plan);
                    if (plan.error == null && isBlankTopicName(topicResponse.topic())
                            && isNonZeroTopicId(topicResponse.topicId())) {
                        neededTopicIds.add(topicResponse.topicId());
                    }
                }
            }
        }

        if (plans.isEmpty()) {
            return context.forwardResponse(header, response);
        }

        if (!neededTopicIds.isEmpty()) {
            return context.topicNames(neededTopicIds)
                    .thenCompose(mapping -> processFetchPlans(header, response, plans, mapping, context));
        }
        return processFetchPlans(header, response, plans, TopicNameMapping.EMPTY, context);
    }

    static String deriveObjectKey(StorageMapping mapping, String topic, byte[] sha256) {
        return mapping.keyPrefix() + topic + "/" + LOWER_HEX.formatHex(sha256);
    }

    static StorageTarget toStorageTarget(StorageMapping mapping, String topic) {
        return new StorageTarget(
                mapping.name(),
                mapping.bucketName(),
                mapping.region(),
                mapping.roleArn(),
                mapping.accountId(),
                mapping.externalId(),
                topic
        );
    }

    static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }

    private CompletionStage<RequestFilterResult> handleProduceRequest(
            RequestHeaderData header,
            ProduceRequestData request,
            TopicNameMapping topicNames,
            FilterContext context
    ) {
        Map<ProducePartitionKey, Errors> partitionErrors = new HashMap<>();
        List<ProducePartitionPlan> partitionPlans = new ArrayList<>();
        List<UploadTask> uploadTasks = new ArrayList<>();

        for (ProduceRequestData.TopicProduceData topicData : request.topicData()) {
            String topicName = resolveProduceTopicName(topicData, topicNames);
            if (topicName == null) {
                for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
                    partitionErrors.put(ProducePartitionKey.of(topicData, partitionData), Errors.REQUEST_TIMED_OUT);
                }
                LOGGER.warn("Failed to resolve topicId on produce; failing affected partitions");
                continue;
            }

            ProduceResolution resolution = resolver.resolveForProduce(topicName);
            switch (resolution) {
                case ProduceResolution.Unmapped() -> {
                    // Topic has no active mapping; pass through unchanged.
                }
                case ProduceResolution.Conflict(var ignored) -> {
                    for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
                        partitionErrors.put(ProducePartitionKey.of(topicData, partitionData), Errors.REQUEST_TIMED_OUT);
                    }
                    LOGGER.warn("Conflicting active mappings for topic={}; failing produce", topicName);
                }
                case ProduceResolution.Found(StorageMapping mapping) -> {
                    long effectiveThreshold = mapping.thresholdBytes() != null
                            ? mapping.thresholdBytes()
                            : defaultThresholdBytes;
                    StorageTarget target = toStorageTarget(mapping, topicName);

                    for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
                        Records records = (Records) partitionData.records();
                        if (!(records instanceof MemoryRecords memoryRecords) || memoryRecords.sizeInBytes() == 0) {
                            continue;
                        }
                        ProducePartitionKey key = ProducePartitionKey.of(topicData, partitionData);
                        var plan = new ProducePartitionPlan(topicName, partitionData, memoryRecords);
                        List<UploadTask> partitionUploads = new ArrayList<>();

                        RecordStream.ofRecordsWithIndex(memoryRecords).forEachRecord((batch, record, index) -> {
                            if (partitionErrors.containsKey(key)) {
                                return;
                            }
                            ByteBuffer valueBuf = record.value();
                            if (valueBuf == null) {
                                return;
                            }
                            int size = valueBuf.remaining();
                            if (size == 0) {
                                return;
                            }
                            if (size > maxValueBytes) {
                                partitionErrors.put(key, Errors.MESSAGE_TOO_LARGE);
                                LOGGER.warn("Rejecting produce record exceeding maxValueBytes topic={} partition={} size={}",
                                        topicName, partitionData.index(), size);
                                return;
                            }
                            if (size > effectiveThreshold) {
                                byte[] valueBytes = copyBytes(valueBuf);
                                byte[] digest = sha256(valueBytes);
                                var envelope = new ClaimCheckEnvelope(size, digest, mapping.name());
                                byte[] encodedEnvelope = envelopeCodec.encode(envelope);
                                String objectKey = deriveObjectKey(mapping, topicName, digest);
                                partitionUploads.add(new UploadTask(
                                        key, plan, index, target, objectKey, valueBytes, encodedEnvelope, size, digest
                                ));
                            }
                        });

                        if (!partitionErrors.containsKey(key) && !partitionUploads.isEmpty()) {
                            partitionPlans.add(plan);
                            uploadTasks.addAll(partitionUploads);
                        }
                    }
                }
            }
        }

        if (!partitionErrors.isEmpty()) {
            return CompletableFuture.completedStage(
                    buildProduceFailureResult(header, request, partitionErrors, context)
            );
        }

        if (uploadTasks.isEmpty()) {
            return context.forwardRequest(header, request);
        }

        return executeUploadsSequentially(uploadTasks, 0, partitionErrors)
                .thenApply(ignored -> {
                    if (!partitionErrors.isEmpty()) {
                        return buildProduceFailureResult(header, request, partitionErrors, context);
                    }
                    for (ProducePartitionPlan plan : partitionPlans) {
                        int capacity = Math.max(1024, plan.memoryRecords.sizeInBytes());
                        MemoryRecords rewritten = RecordStream.ofRecordsWithIndex(plan.memoryRecords)
                                .toMemoryRecords(
                                        context.createByteBufferOutputStream(capacity),
                                        new ValueReplacingTransform(plan.replacements)
                                );
                        plan.partitionData.setRecords(rewritten);
                    }
                    return context.requestFilterResultBuilder().forward(header, request).build();
                });
    }

    private CompletionStage<Void> executeUploadsSequentially(
            List<UploadTask> tasks,
            int index,
            Map<ProducePartitionKey, Errors> partitionErrors
    ) {
        if (index >= tasks.size() || !partitionErrors.isEmpty()) {
            return CompletableFuture.completedStage(null);
        }

        UploadTask task = tasks.get(index);
        CompletionStage<Void> putStage;
        try {
            putStage = Objects.requireNonNull(
                    objectStore.put(task.target, task.objectKey, task.valueBytes),
                    "objectStore.put returned null stage");
        } catch (RuntimeException e) {
            partitionErrors.put(task.partitionKey, Errors.REQUEST_TIMED_OUT);
            LOGGER.warn("Object store put threw synchronously topic={} partition={} size={} digestPrefix={}",
                    task.plan.topic, task.plan.partitionData.index(), task.size, digestPrefix(task.digest));
            return CompletableFuture.completedStage(null);
        }

        return dispatchOnFilterThread(putStage).handle((unused, throwable) -> {
            if (throwable != null) {
                partitionErrors.put(task.partitionKey, Errors.REQUEST_TIMED_OUT);
                LOGGER.warn("Object store upload failed topic={} partition={} size={} digestPrefix={} kind={}",
                        task.plan.topic, task.plan.partitionData.index(), task.size,
                        digestPrefix(task.digest), extractFailureKind(throwable));
                return false;
            }
            task.plan.replacements.put(task.recordIndex, task.encodedEnvelope);
            LOGGER.debug("Offloaded record value topic={} partition={} size={} digestPrefix={}",
                    task.plan.topic, task.plan.partitionData.index(), task.size, digestPrefix(task.digest));
            return true;
        }).thenCompose(succeeded -> {
            if (!succeeded) {
                return CompletableFuture.completedStage(null);
            }
            return executeUploadsSequentially(tasks, index + 1, partitionErrors);
        });
    }

    private RequestFilterResult buildProduceFailureResult(
            RequestHeaderData header,
            ProduceRequestData request,
            Map<ProducePartitionKey, Errors> partitionErrors,
            FilterContext context
    ) {
        if (request.acks() == 0) {
            LOGGER.warn("Closing connection after acks=0 produce failure");
            return context.requestFilterResultBuilder().withCloseConnection().build();
        }

        var response = new ProduceResponseData();
        for (ProduceRequestData.TopicProduceData topicData : request.topicData()) {
            var topicResponse = new ProduceResponseData.TopicProduceResponse()
                    .setName(topicData.name())
                    .setTopicId(topicData.topicId());
            for (ProduceRequestData.PartitionProduceData partitionData : topicData.partitionData()) {
                Errors error = partitionErrors.getOrDefault(
                        ProducePartitionKey.of(topicData, partitionData),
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

        var responseHeader = new ResponseHeaderData().setCorrelationId(header.correlationId());
        return context.requestFilterResultBuilder()
                .shortCircuitResponse(responseHeader, response)
                .build();
    }

    private FetchPartitionPlan scanFetchPartition(
            FetchResponseData.FetchableTopicResponse topicResponse,
            FetchResponseData.PartitionData partitionData,
            MemoryRecords memoryRecords
    ) {
        var plan = new FetchPartitionPlan(topicResponse, partitionData, memoryRecords);
        RecordStream.ofRecordsWithIndex(memoryRecords).forEachRecord((batch, record, index) -> {
            if (plan.error != null) {
                return;
            }
            ByteBuffer valueBuf = record.value();
            if (!startsWithEnvelopeMagic(valueBuf)) {
                return;
            }
            byte[] rawBytes = copyBytes(valueBuf);
            Optional<ClaimCheckEnvelope> decoded;
            try {
                decoded = envelopeCodec.decode(rawBytes);
            } catch (InvalidEnvelopeException e) {
                plan.error = Errors.CORRUPT_MESSAGE;
                LOGGER.warn("Malformed claim-check envelope topic={} partition={}",
                        safeTopicLabel(topicResponse), partitionData.partitionIndex());
                return;
            }
            if (decoded.isEmpty()) {
                return;
            }
            ClaimCheckEnvelope envelope = decoded.get();
            if (envelope.originalSize() > maxValueBytes) {
                plan.error = Errors.CORRUPT_MESSAGE;
                LOGGER.warn("Envelope originalSize exceeds maxValueBytes topic={} partition={} size={}",
                        safeTopicLabel(topicResponse), partitionData.partitionIndex(), envelope.originalSize());
                return;
            }
            plan.envelopes.add(new EnvelopeEntry(index, envelope));
        });

        if (plan.error == null && plan.envelopes.isEmpty()) {
            return null;
        }
        return plan;
    }

    private CompletionStage<ResponseFilterResult> processFetchPlans(
            ResponseHeaderData header,
            FetchResponseData response,
            List<FetchPartitionPlan> plans,
            TopicNameMapping topicNames,
            FilterContext context
    ) {
        List<DownloadTask> downloadTasks = new ArrayList<>();

        for (FetchPartitionPlan plan : plans) {
            if (plan.error != null) {
                continue;
            }
            String topicName = resolveFetchTopicName(plan.topicResponse, topicNames);
            if (topicName == null) {
                plan.error = Errors.UNKNOWN_SERVER_ERROR;
                LOGGER.warn("Failed to resolve topicId on fetch partition={}", plan.partitionData.partitionIndex());
                continue;
            }
            plan.resolvedTopic = topicName;

            List<DownloadTask> partitionTasks = new ArrayList<>(plan.envelopes.size());
            for (EnvelopeEntry entry : plan.envelopes) {
                ClaimCheckEnvelope envelope = entry.envelope;
                FetchResolution resolution = resolver.resolveForFetch(topicName, envelope.storageId());
                switch (resolution) {
                    case FetchResolution.UnknownStorageId(var ignored) -> {
                        plan.error = Errors.UNKNOWN_SERVER_ERROR;
                        LOGGER.warn("Unknown storage id on fetch topic={} partition={} size={} digestPrefix={}",
                                topicName, plan.partitionData.partitionIndex(),
                                envelope.originalSize(), digestPrefix(envelope.sha256()));
                    }
                    case FetchResolution.TopicNotCovered(var ignoredId, var ignoredTopic) -> {
                        plan.error = Errors.CORRUPT_MESSAGE;
                        LOGGER.warn("Storage id does not cover topic on fetch topic={} partition={} size={} digestPrefix={}",
                                topicName, plan.partitionData.partitionIndex(),
                                envelope.originalSize(), digestPrefix(envelope.sha256()));
                    }
                    case FetchResolution.Found(StorageMapping mapping) -> {
                        StorageTarget target = toStorageTarget(mapping, topicName);
                        String objectKey = deriveObjectKey(mapping, topicName, envelope.sha256());
                        partitionTasks.add(new DownloadTask(plan, entry.recordIndex, envelope, target, objectKey));
                    }
                }
                if (plan.error != null) {
                    break;
                }
            }

            if (plan.error == null) {
                downloadTasks.addAll(partitionTasks);
            }
        }

        if (downloadTasks.isEmpty()) {
            applyFetchPlans(plans, context);
            return context.forwardResponse(header, response);
        }

        return executeDownloadsSequentially(downloadTasks, 0)
                .thenApply(ignored -> {
                    applyFetchPlans(plans, context);
                    return context.responseFilterResultBuilder().forward(header, response).build();
                });
    }

    private CompletionStage<Void> executeDownloadsSequentially(List<DownloadTask> tasks, int index) {
        while (index < tasks.size() && tasks.get(index).plan.error != null) {
            index++;
        }
        if (index >= tasks.size()) {
            return CompletableFuture.completedStage(null);
        }

        DownloadTask task = tasks.get(index);
        int nextIndex = index + 1;
        CompletionStage<byte[]> getStage;
        try {
            getStage = Objects.requireNonNull(
                    objectStore.get(task.target, task.objectKey),
                    "objectStore.get returned null stage");
        } catch (RuntimeException e) {
            task.plan.error = mapFetchStoreFailure(e);
            LOGGER.warn("Object store get threw synchronously topic={} partition={} size={} digestPrefix={}",
                    task.plan.resolvedTopic, task.plan.partitionData.partitionIndex(),
                    task.envelope.originalSize(), digestPrefix(task.envelope.sha256()));
            return executeDownloadsSequentially(tasks, nextIndex);
        }

        return dispatchOnFilterThread(getStage).handle((bytes, throwable) -> {
            if (throwable != null) {
                Errors error = mapFetchStoreFailure(throwable);
                task.plan.error = error;
                LOGGER.warn("Object store download failed topic={} partition={} size={} digestPrefix={} kind={} error={}",
                        task.plan.resolvedTopic, task.plan.partitionData.partitionIndex(),
                        task.envelope.originalSize(), digestPrefix(task.envelope.sha256()),
                        extractFailureKind(throwable), error);
                return null;
            }
            if (bytes == null
                    || bytes.length != task.envelope.originalSize()
                    || !MessageDigest.isEqual(sha256(bytes), task.envelope.sha256())) {
                task.plan.error = Errors.CORRUPT_MESSAGE;
                LOGGER.warn("Downloaded object failed integrity check topic={} partition={} expectedSize={} actualSize={} digestPrefix={}",
                        task.plan.resolvedTopic, task.plan.partitionData.partitionIndex(),
                        task.envelope.originalSize(), bytes != null ? bytes.length : -1,
                        digestPrefix(task.envelope.sha256()));
                return null;
            }
            task.plan.restoredValues.put(task.recordIndex, bytes);
            task.plan.restoredBytesTotal += bytes.length;
            LOGGER.debug("Restored record value topic={} partition={} size={} digestPrefix={}",
                    task.plan.resolvedTopic, task.plan.partitionData.partitionIndex(),
                    bytes.length, digestPrefix(task.envelope.sha256()));
            return null;
        }).thenCompose(ignored -> executeDownloadsSequentially(tasks, nextIndex));
    }

    private void applyFetchPlans(List<FetchPartitionPlan> plans, FilterContext context) {
        for (FetchPartitionPlan plan : plans) {
            if (plan.error != null) {
                plan.partitionData.setErrorCode(plan.error.code());
                plan.partitionData.setRecords(MemoryRecords.EMPTY);
            } else if (!plan.restoredValues.isEmpty()) {
                long estimated = (long) plan.memoryRecords.sizeInBytes() + plan.restoredBytesTotal;
                int capacity = (int) Math.min(Integer.MAX_VALUE, Math.max(1024L, estimated));
                MemoryRecords rewritten = RecordStream.ofRecordsWithIndex(plan.memoryRecords)
                        .toMemoryRecords(
                                context.createByteBufferOutputStream(capacity),
                                new ValueReplacingTransform(plan.restoredValues)
                        );
                plan.partitionData.setRecords(rewritten);
            }
        }
    }

    private <T> CompletionStage<T> dispatchOnFilterThread(CompletionStage<T> stage) {
        if (dispatchExecutor == null) {
            return stage;
        }
        return dispatchExecutor.completeOnFilterDispatchThread(stage);
    }

    private static Errors mapFetchStoreFailure(Throwable throwable) {
        Throwable cause = unwrap(throwable);
        if (cause instanceof ObjectStoreException storeException
                && storeException.kind() == ObjectStoreFailureKind.NOT_FOUND) {
            return Errors.CORRUPT_MESSAGE;
        }
        return Errors.UNKNOWN_SERVER_ERROR;
    }

    private static String extractFailureKind(Throwable throwable) {
        Throwable cause = unwrap(throwable);
        if (cause instanceof ObjectStoreException storeException) {
            return storeException.kind().name();
        }
        return cause != null ? cause.getClass().getSimpleName() : "UNKNOWN";
    }

    private static Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static Set<Uuid> collectUnresolvedProduceTopicIds(ProduceRequestData request) {
        Set<Uuid> ids = new LinkedHashSet<>();
        for (ProduceRequestData.TopicProduceData topicData : request.topicData()) {
            if (isBlankTopicName(topicData.name()) && isNonZeroTopicId(topicData.topicId())) {
                ids.add(topicData.topicId());
            }
        }
        return ids;
    }

    private static String resolveProduceTopicName(
            ProduceRequestData.TopicProduceData topicData,
            TopicNameMapping topicNames
    ) {
        if (!isBlankTopicName(topicData.name())) {
            return topicData.name();
        }
        if (isNonZeroTopicId(topicData.topicId())) {
            return topicNames.topicNames().get(topicData.topicId());
        }
        return null;
    }

    private static String resolveFetchTopicName(
            FetchResponseData.FetchableTopicResponse topicResponse,
            TopicNameMapping topicNames
    ) {
        if (!isBlankTopicName(topicResponse.topic())) {
            return topicResponse.topic();
        }
        if (isNonZeroTopicId(topicResponse.topicId())) {
            return topicNames.topicNames().get(topicResponse.topicId());
        }
        return null;
    }

    private static boolean isBlankTopicName(String name) {
        return name == null || name.isEmpty();
    }

    private static boolean isNonZeroTopicId(Uuid topicId) {
        return topicId != null && !Uuid.ZERO_UUID.equals(topicId);
    }

    private static boolean startsWithEnvelopeMagic(ByteBuffer buffer) {
        if (buffer == null || buffer.remaining() < ENVELOPE_MAGIC.length) {
            return false;
        }
        int pos = buffer.position();
        for (int i = 0; i < ENVELOPE_MAGIC.length; i++) {
            if (buffer.get(pos + i) != ENVELOPE_MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] copyBytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    private static String digestPrefix(byte[] sha256) {
        if (sha256 == null || sha256.length == 0) {
            return "";
        }
        return LOWER_HEX.formatHex(sha256, 0, Math.min(4, sha256.length));
    }

    private static String safeTopicLabel(FetchResponseData.FetchableTopicResponse topicResponse) {
        if (!isBlankTopicName(topicResponse.topic())) {
            return topicResponse.topic();
        }
        return topicResponse.topicId() != null ? topicResponse.topicId().toString() : "unknown";
    }

    private record ProducePartitionKey(String topicName, Uuid topicId, int partition) {
        static ProducePartitionKey of(
                ProduceRequestData.TopicProduceData topicData,
                ProduceRequestData.PartitionProduceData partitionData
        ) {
            return new ProducePartitionKey(topicData.name(), topicData.topicId(), partitionData.index());
        }
    }

    private static final class ProducePartitionPlan {
        final String topic;
        final ProduceRequestData.PartitionProduceData partitionData;
        final MemoryRecords memoryRecords;
        final Map<Integer, byte[]> replacements = new HashMap<>();

        ProducePartitionPlan(
                String topic,
                ProduceRequestData.PartitionProduceData partitionData,
                MemoryRecords memoryRecords
        ) {
            this.topic = topic;
            this.partitionData = partitionData;
            this.memoryRecords = memoryRecords;
        }
    }

    private record UploadTask(
            ProducePartitionKey partitionKey,
            ProducePartitionPlan plan,
            int recordIndex,
            StorageTarget target,
            String objectKey,
            byte[] valueBytes,
            byte[] encodedEnvelope,
            int size,
            byte[] digest
    ) {
    }

    private record EnvelopeEntry(int recordIndex, ClaimCheckEnvelope envelope) {
    }

    private static final class FetchPartitionPlan {
        final FetchResponseData.FetchableTopicResponse topicResponse;
        final FetchResponseData.PartitionData partitionData;
        final MemoryRecords memoryRecords;
        final List<EnvelopeEntry> envelopes = new ArrayList<>();
        final Map<Integer, byte[]> restoredValues = new HashMap<>();
        String resolvedTopic;
        Errors error;
        long restoredBytesTotal;

        FetchPartitionPlan(
                FetchResponseData.FetchableTopicResponse topicResponse,
                FetchResponseData.PartitionData partitionData,
                MemoryRecords memoryRecords
        ) {
            this.topicResponse = topicResponse;
            this.partitionData = partitionData;
            this.memoryRecords = memoryRecords;
        }
    }

    private record DownloadTask(
            FetchPartitionPlan plan,
            int recordIndex,
            ClaimCheckEnvelope envelope,
            StorageTarget target,
            String objectKey
    ) {
    }

    private static final class ValueReplacingTransform implements RecordTransform<Integer> {

        private final Map<Integer, byte[]> replacements;
        private byte currentBatchMagic;
        private ByteBuffer currentReplacement;

        ValueReplacingTransform(Map<Integer, byte[]> replacements) {
            this.replacements = replacements;
        }

        @Override
        public void initBatch(RecordBatch batch) {
            this.currentBatchMagic = batch.magic();
        }

        @Override
        public void init(Integer state, Record record) {
            byte[] bytes = state != null ? replacements.get(state) : null;
            this.currentReplacement = bytes != null ? ByteBuffer.wrap(bytes) : null;
        }

        @Override
        public void resetAfterTransform(Integer state, Record record) {
            this.currentReplacement = null;
        }

        @Override
        public long transformOffset(Record record) {
            return record.offset();
        }

        @Override
        public long transformTimestamp(Record record) {
            return record.timestamp();
        }

        @Override
        public ByteBuffer transformKey(Record record) {
            return record.key();
        }

        @Override
        public ByteBuffer transformValue(Record record) {
            return currentReplacement != null ? currentReplacement.duplicate() : record.value();
        }

        @Override
        public Header[] transformHeaders(Record record) {
            return currentBatchMagic >= RecordBatch.MAGIC_VALUE_V2 ? record.headers() : null;
        }
    }
}
