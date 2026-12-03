/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.Objects;

import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.StorageResolver;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.MappingSourceFactory;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;

/**
 * Kroxylicious {@link FilterFactory} plugin for the record claim-check filter (ADR 0007, ADR 0010).
 *
 * <p>Resolves the configured {@link MappingSourceFactory} and {@link ObjectStoreFactory} plugins,
 * creates shared filter resources once in {@link #initialize}, and releases them in {@link #close}.
 */
@Plugin(configType = ClaimCheckConfig.class)
public final class ClaimCheck implements FilterFactory<ClaimCheckConfig, ClaimCheck.Resources> {

    public ClaimCheck() {
        // Required by ServiceLoader / Kroxylicious plugin discovery.
    }

    @Override
    public Resources initialize(FilterFactoryContext context, ClaimCheckConfig config) {
        Objects.requireNonNull(context, "context");
        if (config == null) {
            throw new IllegalArgumentException("ClaimCheck configuration is required");
        }

        MappingSourceFactory<?> mappingSourceFactory =
                context.pluginInstance(MappingSourceFactory.class, config.mappingSource());
        ObjectStoreFactory<?> objectStoreFactory =
                context.pluginInstance(ObjectStoreFactory.class, config.objectStore());

        MappingSource mappingSource = createMappingSource(mappingSourceFactory, config.mappingSourceConfig());
        StorageResolver resolver = new StorageResolver(mappingSource, config.topicOwnership());

        ObjectStore objectStore;
        try {
            objectStore = createObjectStore(objectStoreFactory, config.objectStoreConfig());
        } catch (RuntimeException e) {
            try {
                resolver.close();
            } catch (RuntimeException closeError) {
                e.addSuppressed(closeError);
            }
            throw e;
        }

        return new Resources(
                resolver,
                objectStore,
                new EnvelopeCodec(),
                config.thresholdBytes(),
                config.maxValueBytes()
        );
    }

    @Override
    public ClaimCheckFilter createFilter(FilterFactoryContext context, Resources resources) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(resources, "resources");
        return new ClaimCheckFilter(
                resources.resolver(),
                resources.objectStore(),
                resources.envelopeCodec(),
                resources.defaultThresholdBytes(),
                resources.maxValueBytes(),
                context.filterDispatchExecutor()
        );
    }

    @Override
    public void close(Resources resources) {
        if (resources == null) {
            return;
        }
        RuntimeException failure = null;
        try {
            resources.resolver().close();
        } catch (RuntimeException e) {
            failure = e;
        }
        try {
            resources.objectStore().close();
        } catch (RuntimeException e) {
            if (failure != null) {
                failure.addSuppressed(e);
            } else {
                failure = e;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @SuppressWarnings("unchecked")
    private static <C> MappingSource createMappingSource(MappingSourceFactory<C> factory, Object rawConfig) {
        validatePluginConfigType(factory, rawConfig, "mappingSourceConfig");
        MappingSource source = factory.create((C) rawConfig);
        if (source == null) {
            throw new IllegalStateException("mappingSource plugin returned null MappingSource");
        }
        return source;
    }

    @SuppressWarnings("unchecked")
    private static <C> ObjectStore createObjectStore(ObjectStoreFactory<C> factory, Object rawConfig) {
        validatePluginConfigType(factory, rawConfig, "objectStoreConfig");
        ObjectStore store = factory.create((C) rawConfig);
        if (store == null) {
            throw new IllegalStateException("objectStore plugin returned null ObjectStore");
        }
        return store;
    }

    private static void validatePluginConfigType(Object pluginFactory, Object rawConfig, String fieldName) {
        if (rawConfig == null) {
            return;
        }
        Plugin annotation = pluginFactory.getClass().getAnnotation(Plugin.class);
        if (annotation == null) {
            return;
        }
        Class<?> expectedType = annotation.configType();
        if (expectedType != Void.class && !expectedType.isInstance(rawConfig)) {
            throw new IllegalArgumentException(fieldName + " does not match expected plugin config type "
                    + expectedType.getSimpleName());
        }
    }

    /**
     * Shared resources owned by the {@link ClaimCheck} factory and released in {@link #close}.
     */
    public record Resources(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes
    ) {
        public Resources {
            Objects.requireNonNull(resolver, "resolver");
            Objects.requireNonNull(objectStore, "objectStore");
            Objects.requireNonNull(envelopeCodec, "envelopeCodec");
        }
    }
}
