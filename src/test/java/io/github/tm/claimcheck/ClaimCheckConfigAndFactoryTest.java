/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.channel.embedded.EmbeddedChannel;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.Configuration;
import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.proxy.config.ServiceBasedPluginFactoryRegistry;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.internal.NettyFilterDispatchExecutor;
import io.kroxylicious.proxy.internal.filter.NettyFilterContext;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

import io.github.tm.claimcheck.mapping.FileMappingSourceConfig;
import io.github.tm.claimcheck.mapping.TopicOwnership;
import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.MappingSourceFactory;
import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;
import io.github.tm.claimcheck.spi.RawStorageMapping;
import io.github.tm.claimcheck.store.InMemoryObjectStore;
import io.github.tm.claimcheck.store.InMemoryObjectStoreConfig;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClaimCheckConfigAndFactoryTest {

    private static final String VALID_MAPPINGS_YAML = """
            - apiVersion: claimcheck.example.com/v1alpha1
              kind: StorageMapping
              metadata:
                name: orders-large-payloads
                namespace: team-orders
              spec:
                topics: ["orders.large"]
                bucketName: example-claim-checks-orders
                region: eu-west-1
                roleArn: arn:aws:iam::111122223333:role/claim-check/orders
                externalId: example-external-id-change-me
                keyPrefix: claim-checks/
                thresholdBytes: 1024
                state: active
            """;

    @TempDir
    Path tempDir;

    @Test
    void appliesDefaultBoundsAndRedactsPluginConfigsInToString() {
        var config = new ClaimCheckConfig(
                "FileMappingSource",
                new FileMappingSourceConfig("/secret/path/mappings.yaml"),
                "InMemoryObjectStore",
                new InMemoryObjectStoreConfig("secret-store-id"),
                List.of(new TopicOwnership("team-orders", List.of("orders.*"))),
                null,
                null
        );

        assertEquals(ClaimCheckConfig.DEFAULT_THRESHOLD_BYTES, config.thresholdBytes());
        assertEquals(ClaimCheckConfig.DEFAULT_MAX_VALUE_BYTES, config.maxValueBytes());

        String text = config.toString();
        assertFalse(text.contains("/secret/path/mappings.yaml"));
        assertFalse(text.contains("secret-store-id"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void rejectsBlankPluginNames(String blank) {
        var ownership = List.of(new TopicOwnership("team-orders", List.of("orders.*")));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                blank, null, "InMemoryObjectStore", null, ownership, 1024L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, blank, null, ownership, 1024L, 4096L));
    }

    @Test
    void rejectsInvalidBoundsAndOwnership() {
        var ownership = List.of(new TopicOwnership("team-orders", List.of("orders.*")));

        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, null, 1024L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null,
                Arrays.asList(new TopicOwnership("team-orders", List.of("orders.*")), null), 1024L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ownership, 0L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ownership, -1L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ownership, 4096L, 2048L));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ownership, 1024L, (long) Integer.MAX_VALUE + 1));
    }

    @Test
    void parsesProxyYamlAndInitializesFilterThroughKroxyliciousPluginMechanism() throws IOException {
        Path mappingFile = tempDir.resolve("mappings.yaml");
        Files.writeString(mappingFile, VALID_MAPPINGS_YAML, StandardCharsets.UTF_8);

        String proxyYaml = """
                virtualClusters:
                  - name: demo
                    targetCluster:
                      bootstrapServers: localhost:9092
                    gateways:
                      - name: default
                        portIdentifiesNode:
                          bootstrapAddress: localhost:9192
                filterDefinitions:
                  - name: claim-check
                    type: ClaimCheck
                    config:
                      mappingSource: FileMappingSource
                      mappingSourceConfig:
                        path: %s
                      objectStore: InMemoryObjectStore
                      objectStoreConfig: {}
                      topicOwnership:
                        - namespace: team-orders
                          topics: ["orders.*"]
                      thresholdBytes: 2048
                      maxValueBytes: 65536
                defaultFilters:
                  - claim-check
                """.formatted(mappingFile);

        var parser = new ConfigParser();
        Configuration configuration = parser.parseConfiguration(proxyYaml);
        NamedFilterDefinition filterDef = configuration.filterDefinitions().getFirst();
        assertEquals("ClaimCheck", filterDef.type());

        ClaimCheckConfig parsedConfig = assertInstanceOf(ClaimCheckConfig.class, filterDef.config());
        assertEquals("FileMappingSource", parsedConfig.mappingSource());
        assertInstanceOf(FileMappingSourceConfig.class, parsedConfig.mappingSourceConfig());
        assertEquals("InMemoryObjectStore", parsedConfig.objectStore());
        assertInstanceOf(InMemoryObjectStoreConfig.class, parsedConfig.objectStoreConfig());
        assertEquals(2048L, parsedConfig.thresholdBytes());
        assertEquals(65536L, parsedConfig.maxValueBytes());

        var channel = new EmbeddedChannel();
        try {
            var context = new NettyFilterContext(channel.eventLoop(), new ServiceBasedPluginFactoryRegistry());
            FilterFactory<?, ?> loaded = context.pluginInstance(FilterFactory.class, "ClaimCheck");
            ClaimCheck factory = assertInstanceOf(ClaimCheck.class, loaded);

            ClaimCheck.Resources resources = factory.initialize(context, parsedConfig);
            try {
                assertNotNull(factory.createFilter(context, resources));
                assertEquals(1, resources.resolver().currentSnapshot().mappingsById().size());
            } finally {
                factory.close(resources);
            }
            assertTrue(((InMemoryObjectStore.Handle) resources.objectStore()).isClosed());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void unknownPluginNamesFailStartupAndListKnownNames() {
        var channel = new EmbeddedChannel();
        try {
            var context = new NettyFilterContext(channel.eventLoop(), new ServiceBasedPluginFactoryRegistry());
            var factory = new ClaimCheck();
            var ownership = List.of(new TopicOwnership("team-orders", List.of("orders.*")));

            var badMapping = new ClaimCheckConfig(
                    "UnknownMappingSource", null, "InMemoryObjectStore", null, ownership, 1024L, 4096L);
            UnknownPluginInstanceException mappingEx = assertThrows(
                    UnknownPluginInstanceException.class,
                    () -> factory.initialize(context, badMapping)
            );
            assertTrue(mappingEx.getMessage().contains("FileMappingSource"));

            var badStore = new ClaimCheckConfig(
                    "FileMappingSource", new FileMappingSourceConfig("/tmp/unused.yaml"),
                    "UnknownObjectStore", null, ownership, 1024L, 4096L);
            UnknownPluginInstanceException storeEx = assertThrows(
                    UnknownPluginInstanceException.class,
                    () -> factory.initialize(context, badStore)
            );
            assertTrue(storeEx.getMessage().contains("InMemoryObjectStore"));
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void closesMappingSourceWhenObjectStoreInitializationFails() {
        var sourceClosed = new AtomicBoolean(false);
        var channel = new EmbeddedChannel();
        try {
            FilterFactoryContext context = new FilterFactoryContext() {
                @Override
                public FilterDispatchExecutor filterDispatchExecutor() {
                    return NettyFilterDispatchExecutor.eventLoopExecutor(channel.eventLoop());
                }

                @Override
                @SuppressWarnings("unchecked")
                public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                    if (pluginClass == MappingSourceFactory.class) {
                        MappingSourceFactory<Object> msf = cfg -> new MappingSource() {
                            @Override
                            public List<RawStorageMapping> load() {
                                return List.of();
                            }

                            @Override
                            public void watch(MappingChangeListener listener) {
                            }

                            @Override
                            public void close() {
                                sourceClosed.set(true);
                            }
                        };
                        return (P) msf;
                    }
                    if (pluginClass == ObjectStoreFactory.class) {
                        ObjectStoreFactory<Object> osf = cfg -> {
                            throw new IllegalStateException("object store init failed");
                        };
                        return (P) osf;
                    }
                    throw new UnknownPluginInstanceException("unknown");
                }

                @Override
                public <P> Set<String> pluginImplementationNames(Class<P> pluginClass) {
                    return Set.of();
                }
            };

            var config = new ClaimCheckConfig(
                    "FakeMapping", null, "FailingStore", null,
                    List.of(new TopicOwnership("team-orders", List.of("orders.*"))), 1024L, 4096L);

            assertThrows(IllegalStateException.class, () -> new ClaimCheck().initialize(context, config));
            assertTrue(sourceClosed.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void closeReleasesBothResolverAndObjectStoreEvenWhenFirstCloseThrows() {
        var storeClosed = new AtomicBoolean(false);
        var channel = new EmbeddedChannel();
        try {
            FilterFactoryContext context = new FilterFactoryContext() {
                @Override
                public FilterDispatchExecutor filterDispatchExecutor() {
                    return NettyFilterDispatchExecutor.eventLoopExecutor(channel.eventLoop());
                }

                @Override
                @SuppressWarnings("unchecked")
                public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                    if (pluginClass == MappingSourceFactory.class) {
                        MappingSourceFactory<Object> msf = cfg -> new MappingSource() {
                            @Override
                            public List<RawStorageMapping> load() {
                                return List.of();
                            }

                            @Override
                            public void watch(MappingChangeListener listener) {
                            }

                            @Override
                            public void close() {
                                throw new IllegalStateException("mapping source close failed");
                            }
                        };
                        return (P) msf;
                    }
                    if (pluginClass == ObjectStoreFactory.class) {
                        ObjectStoreFactory<Object> osf = cfg -> new ObjectStore() {
                            @Override
                            public java.util.concurrent.CompletionStage<Void> put(
                                    io.github.tm.claimcheck.spi.StorageTarget target, String objectKey, byte[] value) {
                                return java.util.concurrent.CompletableFuture.completedStage(null);
                            }

                            @Override
                            public java.util.concurrent.CompletionStage<byte[]> get(
                                    io.github.tm.claimcheck.spi.StorageTarget target, String objectKey) {
                                return java.util.concurrent.CompletableFuture.completedStage(new byte[0]);
                            }

                            @Override
                            public void close() {
                                storeClosed.set(true);
                            }
                        };
                        return (P) osf;
                    }
                    throw new UnknownPluginInstanceException("unknown");
                }

                @Override
                public <P> Set<String> pluginImplementationNames(Class<P> pluginClass) {
                    return Set.of();
                }
            };

            var factory = new ClaimCheck();
            var config = new ClaimCheckConfig(
                    "FakeMapping", null, "FakeStore", null,
                    List.of(new TopicOwnership("team-orders", List.of("orders.*"))), 1024L, 4096L);
            ClaimCheck.Resources resources = factory.initialize(context, config);

            assertThrows(IllegalStateException.class, () -> factory.close(resources));
            assertTrue(storeClosed.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
