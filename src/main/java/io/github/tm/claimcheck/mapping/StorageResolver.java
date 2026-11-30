/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.RawStorageMapping;

/**
 * Holds the active {@link MappingSnapshot} and swaps it atomically when the {@link MappingSource}
 * delivers updates.
 *
 * <p>Resolution methods read only the in-memory snapshot and perform no I/O.
 */
public final class StorageResolver implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(StorageResolver.class);

    private final MappingSource source;
    private final List<TopicOwnership> ownershipRules;
    private final AtomicReference<MappingSnapshot> snapshot;

    /**
     * Initializes the resolver by loading initial mappings synchronously and subscribing to updates.
     *
     * <p>If the initial {@link MappingSource#load()} fails, the exception propagates so proxy
     * startup fails fast. Subsequent reload failures keep the last good snapshot.
     */
    public StorageResolver(MappingSource source, List<TopicOwnership> ownershipRules) {
        this.source = Objects.requireNonNull(source, "source");
        try {
            this.ownershipRules = List.copyOf(Objects.requireNonNull(ownershipRules, "ownershipRules"));
            List<RawStorageMapping> initial = Objects.requireNonNull(source.load(), "initial mappings");
            this.snapshot = new AtomicReference<>(buildAndReport(initial));
            source.watch(new SnapshotUpdater());
        } catch (RuntimeException e) {
            try {
                source.close();
            } catch (RuntimeException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }
    }

    public ProduceResolution resolveForProduce(String topic) {
        return snapshot.get().resolveForProduce(topic);
    }

    public FetchResolution resolveForFetch(String topic, String storageId) {
        return snapshot.get().resolveForFetch(topic, storageId);
    }

    public MappingSnapshot currentSnapshot() {
        return snapshot.get();
    }

    @Override
    public void close() {
        source.close();
    }

    private MappingSnapshot buildAndReport(List<RawStorageMapping> mappings) {
        MappingSnapshot built = MappingSnapshot.build(mappings, ownershipRules);
        for (RejectedMapping rejected : built.rejectedMappings()) {
            LOGGER.warn("Rejected storage mapping namespace={} name={}: {}",
                    rejected.namespace(), rejected.name(), rejected.reason());
        }
        return built;
    }

    private final class SnapshotUpdater implements MappingChangeListener {

        @Override
        public void onMappings(List<RawStorageMapping> mappings) {
            if (mappings == null) {
                LOGGER.warn("Ignoring null mapping update; keeping previous snapshot");
                return;
            }
            try {
                MappingSnapshot next = buildAndReport(mappings);
                snapshot.set(next);
            } catch (RuntimeException e) {
                LOGGER.warn("Failed to apply mapping update; keeping previous snapshot: {}", e.getMessage());
                LOGGER.debug("Mapping update error details", e);
            }
        }

        @Override
        public void onFailure(Throwable cause) {
            String message = cause != null ? cause.getMessage() : "unknown error";
            LOGGER.warn("Failed to reload storage mappings; keeping previous snapshot: {}", message);
            LOGGER.debug("Storage mapping reload failure details", cause);
        }
    }
}
