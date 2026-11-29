/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.tm.claimcheck.spi.RawStorageMapping;

/**
 * Immutable point-in-time snapshot of validated mappings, ownership checks, and rejections.
 *
 * <p>Safe for concurrent, lock-free reads from filter threads with no I/O.
 */
public final class MappingSnapshot {

    private final Map<String, StorageMapping> mappingsById;
    private final List<StorageMapping> activeMappings;
    private final List<RejectedMapping> rejectedMappings;

    private MappingSnapshot(
            Map<String, StorageMapping> mappingsById,
            List<StorageMapping> activeMappings,
            List<RejectedMapping> rejectedMappings
    ) {
        this.mappingsById = Map.copyOf(mappingsById);
        this.activeMappings = List.copyOf(activeMappings);
        this.rejectedMappings = List.copyOf(rejectedMappings);
    }

    /**
     * Builds an immutable snapshot from raw mappings and proxy-wide ownership rules.
     *
     * <p>Applies validation, topic ownership enforcement, and duplicate storage ID handling.
     * Invalid or unauthorized mappings are recorded in {@link #rejectedMappings()} without
     * stopping valid mappings from loading.
     */
    public static MappingSnapshot build(
            List<RawStorageMapping> rawMappings,
            List<TopicOwnership> ownershipRules
    ) {
        Objects.requireNonNull(rawMappings, "rawMappings");
        Objects.requireNonNull(ownershipRules, "ownershipRules");

        Map<String, List<TopicOwnership>> ownershipByNamespace = indexOwnership(ownershipRules);
        List<RejectedMapping> rejected = new ArrayList<>();
        Map<String, List<StorageMapping>> groupedById = new LinkedHashMap<>();

        for (RawStorageMapping raw : rawMappings) {
            if (raw == null) {
                rejected.add(new RejectedMapping(null, null, "mapping entry is null"));
                continue;
            }

            StorageMapping mapping;
            try {
                mapping = StorageMapping.fromRaw(raw);
            } catch (InvalidMappingException e) {
                rejected.add(new RejectedMapping(raw.namespace(), raw.name(), e.getMessage()));
                continue;
            }

            String unauthorizedPattern = findUnauthorizedPattern(mapping, ownershipByNamespace);
            if (unauthorizedPattern != null) {
                rejected.add(new RejectedMapping(
                        mapping.namespace(),
                        mapping.name(),
                        "namespace does not own topic pattern: " + unauthorizedPattern
                ));
                continue;
            }

            groupedById.computeIfAbsent(mapping.name(), ignored -> new ArrayList<>()).add(mapping);
        }

        Map<String, StorageMapping> mappingsById = new LinkedHashMap<>();
        List<StorageMapping> activeMappings = new ArrayList<>();

        for (Map.Entry<String, List<StorageMapping>> entry : groupedById.entrySet()) {
            List<StorageMapping> group = entry.getValue();
            if (group.size() > 1) {
                for (StorageMapping duplicate : group) {
                    rejected.add(new RejectedMapping(
                            duplicate.namespace(),
                            duplicate.name(),
                            "duplicate storage id"
                    ));
                }
                continue;
            }

            StorageMapping valid = group.getFirst();
            mappingsById.put(valid.name(), valid);
            if (valid.state() == MappingState.ACTIVE) {
                activeMappings.add(valid);
            }
        }

        return new MappingSnapshot(mappingsById, activeMappings, rejected);
    }

    /**
     * Resolves the {@link MappingState#ACTIVE} mapping for a produce to {@code topic}.
     */
    public ProduceResolution resolveForProduce(String topic) {
        Objects.requireNonNull(topic, "topic");
        List<StorageMapping> matches = new ArrayList<>();
        for (StorageMapping mapping : activeMappings) {
            if (mapping.matchesTopic(topic)) {
                matches.add(mapping);
            }
        }
        return switch (matches.size()) {
            case 0 -> new ProduceResolution.Unmapped();
            case 1 -> new ProduceResolution.Found(matches.getFirst());
            default -> new ProduceResolution.Conflict(matches);
        };
    }

    /**
     * Resolves {@code (topic, storageId)} for a fetch (both {@code ACTIVE} and {@code READ_ONLY} qualify).
     */
    public FetchResolution resolveForFetch(String topic, String storageId) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(storageId, "storageId");

        StorageMapping mapping = mappingsById.get(storageId);
        if (mapping == null) {
            return new FetchResolution.UnknownStorageId(storageId);
        }
        if (!mapping.matchesTopic(topic)) {
            return new FetchResolution.TopicNotCovered(storageId, topic);
        }
        return new FetchResolution.Found(mapping);
    }

    public Map<String, StorageMapping> mappingsById() {
        return mappingsById;
    }

    public List<StorageMapping> activeMappings() {
        return activeMappings;
    }

    public List<RejectedMapping> rejectedMappings() {
        return rejectedMappings;
    }

    private static Map<String, List<TopicOwnership>> indexOwnership(List<TopicOwnership> ownershipRules) {
        Map<String, List<TopicOwnership>> byNamespace = new LinkedHashMap<>();
        for (TopicOwnership rule : ownershipRules) {
            Objects.requireNonNull(rule, "ownership rule");
            byNamespace.computeIfAbsent(rule.namespace(), ignored -> new ArrayList<>()).add(rule);
        }
        return byNamespace;
    }

    private static String findUnauthorizedPattern(
            StorageMapping mapping,
            Map<String, List<TopicOwnership>> ownershipByNamespace
    ) {
        List<TopicOwnership> rules = ownershipByNamespace.getOrDefault(mapping.namespace(), List.of());
        for (String topicPattern : mapping.topics()) {
            boolean allowed = false;
            for (TopicOwnership rule : rules) {
                if (rule.allows(topicPattern)) {
                    allowed = true;
                    break;
                }
            }
            if (!allowed) {
                return topicPattern;
            }
        }
        return null;
    }
}
