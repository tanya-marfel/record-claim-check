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
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;

import io.kroxylicious.kafka.common.Uuid;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.metadata.TopicNameMapping;

import io.github.tm.claimcheck.mapping.StorageMapping;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.StorageTarget;

/**
 * Shared stateless helpers for object addressing, topic resolution, async execution,
 * and failure classification within the claim-check filter package.
 */
final class ClaimCheckSupport {

    private static final HexFormat LOWER_HEX = HexFormat.of();

    private ClaimCheckSupport() {
    }

    static void requireArgument(boolean condition, String property, String requirement) {
        if (!condition) {
            throw new IllegalArgumentException("%s %s".formatted(property, requirement));
        }
    }

    static void requireNonBlank(String value, String property) {
        requireArgument(value != null && !value.isBlank(), property, "must not be blank");
    }

    static void validateSizeBounds(long thresholdBytes, String thresholdProperty, long maxValueBytes) {
        requireArgument(thresholdBytes > 0, thresholdProperty, "must be positive");
        requireArgument(maxValueBytes >= thresholdBytes, "maxValueBytes", "must be >= " + thresholdProperty);
        requireArgument(maxValueBytes <= Integer.MAX_VALUE, "maxValueBytes", "must not exceed Integer.MAX_VALUE");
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

    static String digestPrefix(byte[] sha256) {
        if (sha256 == null || sha256.length == 0) {
            return "";
        }
        return LOWER_HEX.formatHex(sha256, 0, Math.min(4, sha256.length));
    }

    static byte[] copyBytes(ByteBuffer buffer) {
        var bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    static Optional<MemoryRecords> nonEmptyMemoryRecords(Object records) {
        if (records instanceof MemoryRecords memoryRecords && memoryRecords.sizeInBytes() > 0) {
            return Optional.of(memoryRecords);
        }
        return Optional.empty();
    }

    static boolean needsTopicNameLookup(String topicName, Uuid topicId) {
        return isEmptyName(topicName) && isNonZeroTopicId(topicId);
    }

    static String resolveTopicName(String topicName, Uuid topicId, TopicNameMapping topicNames) {
        if (!isEmptyName(topicName)) {
            return topicName;
        }
        return isNonZeroTopicId(topicId) ? topicNames.topicNames().get(topicId) : null;
    }

    static String topicLabel(String topicName, Uuid topicId) {
        if (!isEmptyName(topicName)) {
            return topicName;
        }
        return topicId != null ? topicId.toString() : "unknown";
    }

    /**
     * Invokes an async object store call safely (turning synchronous exceptions or null stages
     * into a failed stage) and dispatches completion onto {@code dispatchExecutor} when present.
     */
    static <T> CompletionStage<T> safeAsync(
            Supplier<CompletionStage<T>> call,
            FilterDispatchExecutor dispatchExecutor
    ) {
        CompletionStage<T> stage;
        try {
            stage = Objects.requireNonNull(call.get(), "objectStore returned null CompletionStage");
        } catch (RuntimeException e) {
            return CompletableFuture.failedStage(e);
        }
        return dispatchExecutor == null
                ? stage
                : dispatchExecutor.completeOnFilterDispatchThread(stage);
    }

    static Throwable unwrap(Throwable throwable) {
        var current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    static String failureReason(Throwable throwable) {
        var cause = unwrap(throwable);
        if (cause instanceof ObjectStoreException storeException) {
            return storeException.reason().name();
        }
        return cause != null ? cause.getClass().getSimpleName() : "UNKNOWN";
    }

    private static boolean isEmptyName(String name) {
        return name == null || name.isEmpty();
    }

    private static boolean isNonZeroTopicId(Uuid topicId) {
        return topicId != null && !Uuid.ZERO_UUID.equals(topicId);
    }
}
