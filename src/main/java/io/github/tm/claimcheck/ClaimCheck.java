/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.Objects;
import java.util.function.Function;

import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.Plugin;

import io.micrometer.core.instrument.Metrics;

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
        ClaimCheckSupport.requireArgument(config != null, "ClaimCheck configuration", "is required");

        MappingSourceFactory<?> mappingSourceFactory =
                context.pluginInstance(MappingSourceFactory.class, config.mappingSource());
        ObjectStoreFactory<?> objectStoreFactory =
                context.pluginInstance(ObjectStoreFactory.class, config.objectStore());

        var mappingSource = createMappingSource(mappingSourceFactory, config.mappingSourceConfig());
        var resolver = new StorageResolver(mappingSource, config.topicOwnership());
        var objectStore = createObjectStoreOrCloseResolver(objectStoreFactory, config.objectStoreConfig(), resolver);

        return new Resources(
                resolver,
                objectStore,
                new EnvelopeCodec(),
                config.thresholdBytes(),
                config.maxValueBytes(),
                config.fetchLimits(),
                new ClaimCheckMetrics(Metrics.globalRegistry)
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
                resources.fetchLimits(),
                context.filterDispatchExecutor(),
                System::nanoTime,
                resources.metrics()
        );
    }

    @Override
    public void close(Resources resources) {
        if (resources == null) {
            return;
        }
        closeAll(resources.resolver(), resources.objectStore());
    }

    private static ObjectStore createObjectStoreOrCloseResolver(
            ObjectStoreFactory<?> factory,
            Object rawConfig,
            StorageResolver resolver
    ) {
        try {
            return createObjectStore(factory, rawConfig);
        } catch (RuntimeException e) {
            closeSuppressing(resolver, e);
            throw e;
        }
    }

    private static <C> MappingSource createMappingSource(MappingSourceFactory<C> factory, Object rawConfig) {
        return instantiatePlugin(factory, rawConfig, "mappingSourceConfig", "mappingSource", factory::create);
    }

    private static <C> ObjectStore createObjectStore(ObjectStoreFactory<C> factory, Object rawConfig) {
        return instantiatePlugin(factory, rawConfig, "objectStoreConfig", "objectStore", factory::create);
    }

    @SuppressWarnings("unchecked")
    private static <C, R> R instantiatePlugin(
            Object factory,
            Object rawConfig,
            String configField,
            String pluginField,
            Function<C, R> creator
    ) {
        validatePluginConfigType(factory, rawConfig, configField);
        var instance = creator.apply((C) rawConfig);
        if (instance == null) {
            throw new IllegalStateException(pluginField + " plugin returned null");
        }
        return instance;
    }

    private static void validatePluginConfigType(Object pluginFactory, Object rawConfig, String fieldName) {
        if (rawConfig == null) {
            return;
        }
        var annotation = pluginFactory.getClass().getAnnotation(Plugin.class);
        if (annotation == null) {
            return;
        }
        var expectedType = annotation.configType();
        ClaimCheckSupport.requireArgument(
                expectedType == Void.class || expectedType.isInstance(rawConfig),
                fieldName,
                "does not match expected plugin config type " + expectedType.getSimpleName()
        );
    }

    private static void closeAll(AutoCloseable... closeables) {
        RuntimeException failure = null;
        for (var closeable : closeables) {
            if (closeable == null) {
                continue;
            }
            try {
                closeable.close();
            } catch (RuntimeException e) {
                failure = recordFailure(failure, e);
            } catch (Exception e) {
                failure = recordFailure(failure, new IllegalStateException("Failed to close resource", e));
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static void closeSuppressing(AutoCloseable resource, RuntimeException primary) {
        try {
            resource.close();
        } catch (Exception closeError) {
            primary.addSuppressed(closeError);
        }
    }

    private static RuntimeException recordFailure(RuntimeException existing, RuntimeException next) {
        if (existing == null) {
            return next;
        }
        existing.addSuppressed(next);
        return existing;
    }

    /**
     * Shared resources owned by the {@link ClaimCheck} factory and released in {@link #close}.
     */
    public record Resources(
            StorageResolver resolver,
            ObjectStore objectStore,
            EnvelopeCodec envelopeCodec,
            long defaultThresholdBytes,
            long maxValueBytes,
            FetchLimits fetchLimits,
            ClaimCheckMetrics metrics
    ) {
        public Resources {
            Objects.requireNonNull(resolver, "resolver");
            Objects.requireNonNull(objectStore, "objectStore");
            Objects.requireNonNull(envelopeCodec, "envelopeCodec");
            Objects.requireNonNull(fetchLimits, "fetchLimits");
            Objects.requireNonNull(metrics, "metrics");
        }
    }
}
