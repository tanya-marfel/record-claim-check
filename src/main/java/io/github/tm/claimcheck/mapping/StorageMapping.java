/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import software.amazon.awssdk.regions.Region;

import io.github.tm.claimcheck.spi.RawStorageMapping;

/**
 * Validated, immutable storage mapping telling the proxy where large record values for
 * matching topics are stored and which IAM role to assume.
 *
 * @param namespace      owning namespace of this mapping
 * @param name           storage ID stored in claim-check envelopes (1..253 chars: {@code [a-z0-9.-]})
 * @param topics         non-empty list of topic names or glob patterns covered by this mapping
 * @param bucketName     S3 bucket name
 * @param region         AWS region of the bucket
 * @param roleArn        IAM role ARN assumed by the proxy ({@code arn:aws:iam::{12 digits}:role/{path/name}})
 * @param externalId     optional STS external ID (nullable)
 * @param keyPrefix      optional object key prefix (defaults to {@code ""})
 * @param thresholdBytes optional per-mapping threshold in bytes (nullable; must be {@code > 0} when set)
 * @param state          mapping state (defaults to {@link MappingState#ACTIVE})
 */
public record StorageMapping(
        String namespace,
        String name,
        List<String> topics,
        String bucketName,
        String region,
        String roleArn,
        String externalId,
        String keyPrefix,
        Long thresholdBytes,
        MappingState state
) {

    private static final int MAX_STORAGE_ID_LENGTH = 253;
    private static final int MAX_KEY_PREFIX_BYTES = 512;
    private static final int MIN_EXTERNAL_ID_LENGTH = 2;
    private static final int MAX_EXTERNAL_ID_LENGTH = 1224;

    private static final Pattern STORAGE_ID_PATTERN =
            Pattern.compile("[a-z0-9.-]{1," + MAX_STORAGE_ID_LENGTH + "}");
    private static final Pattern BUCKET_NAME_PATTERN =
            Pattern.compile("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]");
    private static final Pattern IPV4_PATTERN =
            Pattern.compile("\\d{1,3}(\\.\\d{1,3}){3}");
    private static final Pattern ROLE_ARN_PATTERN =
            Pattern.compile("arn:aws:iam::([0-9]{12}):role/((?:[A-Za-z0-9+=,.@_-]+/)*)([A-Za-z0-9+=,.@_-]{1,64})");
    private static final Pattern EXTERNAL_ID_PATTERN =
            Pattern.compile("[\\w+=,.@:/-]{" + MIN_EXTERNAL_ID_LENGTH + "," + MAX_EXTERNAL_ID_LENGTH + "}");

    private static final List<String> RESERVED_BUCKET_PREFIXES = List.of("xn--", "sthree-", "amzn-s3-demo-");
    private static final List<String> RESERVED_BUCKET_SUFFIXES =
            List.of("-s3alias", "--ol-s3", ".mrap", "--x-s3", "--table-s3");

    private static final Set<String> KNOWN_REGIONS = Region.regions().stream()
            .filter(r -> !r.isGlobalRegion())
            .map(Region::id)
            .collect(Collectors.toUnmodifiableSet());

    public StorageMapping {
        validateNamespace(namespace);
        validateStorageId(name);
        topics = validateTopics(topics);
        validateBucketName(bucketName);
        validateRegion(region);
        validateRoleArn(roleArn);
        validateExternalId(externalId);
        keyPrefix = validateKeyPrefix(keyPrefix);
        validateThresholdBytes(thresholdBytes);
        state = state == null ? MappingState.ACTIVE : state;
    }

    /**
     * Converts an unvalidated {@link RawStorageMapping} into a validated {@link StorageMapping}.
     *
     * @throws InvalidMappingException if any field is invalid
     */
    public static StorageMapping fromRaw(RawStorageMapping raw) {
        if (raw == null) {
            throw new InvalidMappingException("mapping must not be null");
        }
        MappingState parsedState = MappingState.parse(raw.state());
        return new StorageMapping(
                raw.namespace(),
                raw.name(),
                raw.topics(),
                raw.bucketName(),
                raw.region(),
                raw.roleArn(),
                raw.externalId(),
                raw.keyPrefix(),
                raw.thresholdBytes(),
                parsedState
        );
    }

    /**
     * Extracts the 12-digit AWS account ID from {@link #roleArn()} (used as expected bucket owner in Step 7).
     */
    public String accountId() {
        Matcher matcher = ROLE_ARN_PATTERN.matcher(roleArn);
        if (!matcher.matches()) {
            throw new IllegalStateException("validated roleArn did not match pattern");
        }
        return matcher.group(1);
    }

    /**
     * Returns {@code true} if any topic name or glob pattern in {@link #topics()} matches {@code topic}.
     */
    public boolean matchesTopic(String topic) {
        Objects.requireNonNull(topic, "topic");
        for (String pattern : topics) {
            if (TopicMatcher.matches(pattern, topic)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String toString() {
        // Never include externalId or sensitive operational fields in logs/exceptions.
        return "StorageMapping[namespace=" + namespace + ", name=" + name + ", state=" + state + "]";
    }

    private static void validateNamespace(String namespace) {
        if (namespace == null || namespace.isBlank() || !namespace.equals(namespace.trim()) || hasControlChars(namespace)) {
            throw new InvalidMappingException("namespace must not be blank");
        }
    }

    private static void validateStorageId(String name) {
        if (name == null || !STORAGE_ID_PATTERN.matcher(name).matches()) {
            throw new InvalidMappingException("invalid storage id");
        }
    }

    private static List<String> validateTopics(List<String> topics) {
        if (topics == null || topics.isEmpty()) {
            throw new InvalidMappingException("topics must not be empty");
        }
        for (String topic : topics) {
            if (!TopicMatcher.isValidTopicPattern(topic)) {
                throw new InvalidMappingException("invalid topic pattern");
            }
        }
        return List.copyOf(topics);
    }

    private static void validateBucketName(String bucketName) {
        if (bucketName == null || !BUCKET_NAME_PATTERN.matcher(bucketName).matches()) {
            throw new InvalidMappingException("invalid bucketName");
        }
        if (bucketName.contains("..") || IPV4_PATTERN.matcher(bucketName).matches()) {
            throw new InvalidMappingException("invalid bucketName");
        }
        for (String prefix : RESERVED_BUCKET_PREFIXES) {
            if (bucketName.startsWith(prefix)) {
                throw new InvalidMappingException("invalid bucketName");
            }
        }
        for (String suffix : RESERVED_BUCKET_SUFFIXES) {
            if (bucketName.endsWith(suffix)) {
                throw new InvalidMappingException("invalid bucketName");
            }
        }
    }

    private static void validateRegion(String region) {
        if (region == null || !KNOWN_REGIONS.contains(region)) {
            throw new InvalidMappingException("unknown AWS region");
        }
    }

    private static void validateRoleArn(String roleArn) {
        if (roleArn == null) {
            throw new InvalidMappingException("roleArn must not be null");
        }
        Matcher matcher = ROLE_ARN_PATTERN.matcher(roleArn);
        if (!matcher.matches()) {
            throw new InvalidMappingException("invalid roleArn");
        }
        String path = matcher.group(2);
        if (path != null && !path.isEmpty()) {
            for (String segment : path.split("/")) {
                if (segment.equals(".") || segment.equals("..")) {
                    throw new InvalidMappingException("invalid roleArn");
                }
            }
        }
    }

    private static void validateExternalId(String externalId) {
        if (externalId != null && !EXTERNAL_ID_PATTERN.matcher(externalId).matches()) {
            throw new InvalidMappingException("invalid externalId");
        }
    }

    private static String validateKeyPrefix(String keyPrefix) {
        if (keyPrefix == null || keyPrefix.isEmpty()) {
            return "";
        }
        if (keyPrefix.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_PREFIX_BYTES
                || keyPrefix.startsWith("/")
                || keyPrefix.contains("..")
                || keyPrefix.contains("\\")
                || hasWhitespaceOrControlChars(keyPrefix)) {
            throw new InvalidMappingException("invalid keyPrefix");
        }
        return keyPrefix;
    }

    private static void validateThresholdBytes(Long thresholdBytes) {
        if (thresholdBytes != null && thresholdBytes <= 0) {
            throw new InvalidMappingException("thresholdBytes must be positive");
        }
    }

    private static boolean hasControlChars(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c <= 0x1F || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasWhitespaceOrControlChars(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (Character.isWhitespace(c) || c <= 0x1F || c == 0x7F) {
                return true;
            }
        }
        return false;
    }
}
