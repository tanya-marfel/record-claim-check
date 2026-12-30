/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.time.Duration;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.channel.embedded.EmbeddedChannel;

import io.kroxylicious.proxy.config.ConfigParser;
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
import io.github.tm.claimcheck.spi.StorageTarget;
import io.github.tm.claimcheck.store.InMemoryObjectStore;
import io.github.tm.claimcheck.store.InMemoryObjectStoreConfig;
import io.github.tm.claimcheck.store.S3ObjectStoreConfig;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClaimCheckConfigAndFactoryTest {

    private static final List<TopicOwnership> ORDERS_OWNERSHIP =
            List.of(new TopicOwnership("team-orders", List.of("orders.*")));

    private static final String ENDPOINT_HOST = "minio.internal.example.com";
    private static final String ENDPOINT_SECRET = "should-not-appear";
    private static final String PLAINTEXT_ENDPOINT_WITH_SECRET =
            "http://" + ENDPOINT_HOST + ":9000/?token=" + ENDPOINT_SECRET;

    private static final String S3_STORE_PROXY_YAML = "proxy-with-s3-store.yaml";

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

    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() {
        channel = new EmbeddedChannel();
    }

    @AfterEach
    void tearDown() {
        if (channel != null) {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void appliesDefaultBoundsAndRedactsPluginConfigsInToString() {
        var config = new ClaimCheckConfig(
                "FileMappingSource",
                new FileMappingSourceConfig("/secret/path/mappings.yaml"),
                "InMemoryObjectStore",
                new InMemoryObjectStoreConfig("secret-store-id"),
                ORDERS_OWNERSHIP,
                null,
                null,
                null,
                null
        );

        assertEquals(ClaimCheckConfig.DEFAULT_THRESHOLD_BYTES, config.thresholdBytes());
        assertEquals(ClaimCheckConfig.DEFAULT_MAX_VALUE_BYTES, config.maxValueBytes());
        assertEquals(new FetchLimits(67_108_864L, 500), config.fetchLimits());

        var text = config.toString();
        assertFalse(text.contains("/secret/path/mappings.yaml"));
        assertFalse(text.contains("secret-store-id"));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void rejectsBlankPluginNames(String blank) {
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                blank, null, "InMemoryObjectStore", null, ORDERS_OWNERSHIP, 1024L, 4096L, null, null));
        assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, blank, null, ORDERS_OWNERSHIP, 1024L, 4096L, null, null));
    }

    @Test
    void rejectsInvalidBoundsAndOwnership() {
        var withNull = Arrays.asList(ORDERS_OWNERSHIP.getFirst(), null);

        assertThrows(IllegalArgumentException.class, () -> configWith(null, 1024L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> configWith(withNull, 1024L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> configWith(ORDERS_OWNERSHIP, 0L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> configWith(ORDERS_OWNERSHIP, -1L, 4096L));
        assertThrows(IllegalArgumentException.class, () -> configWith(ORDERS_OWNERSHIP, 4096L, 2048L));
        assertThrows(IllegalArgumentException.class,
                () -> configWith(ORDERS_OWNERSHIP, 1024L, (long) Integer.MAX_VALUE + 1));
    }

    @Test
    void parsesProxyYamlAndInitializesFilterThroughKroxyliciousPluginMechanism() throws IOException {
        var mappingFile = tempDir.resolve("mappings.yaml");
        Files.writeString(mappingFile, VALID_MAPPINGS_YAML, StandardCharsets.UTF_8);

        var proxyYaml = """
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

        var configuration = new ConfigParser().parseConfiguration(proxyYaml);
        var filterDef = configuration.filterDefinitions().getFirst();
        assertEquals("ClaimCheck", filterDef.type());

        var parsedConfig = assertInstanceOf(ClaimCheckConfig.class, filterDef.config());
        assertEquals("FileMappingSource", parsedConfig.mappingSource());
        assertInstanceOf(FileMappingSourceConfig.class, parsedConfig.mappingSourceConfig());
        assertEquals("InMemoryObjectStore", parsedConfig.objectStore());
        assertInstanceOf(InMemoryObjectStoreConfig.class, parsedConfig.objectStoreConfig());
        assertEquals(2048L, parsedConfig.thresholdBytes());
        assertEquals(65536L, parsedConfig.maxValueBytes());

        var context = serviceLoaderContext();
        var factory = assertInstanceOf(ClaimCheck.class,
                context.pluginInstance(FilterFactory.class, "ClaimCheck"));

        var resources = factory.initialize(context, parsedConfig);
        try {
            assertNotNull(factory.createFilter(context, resources));
            assertEquals(1, resources.resolver().currentSnapshot().mappingsById().size());
        } finally {
            factory.close(resources);
        }
        assertTrue(((InMemoryObjectStore.Handle) resources.objectStore()).isClosed());
    }

    @Test
    void aPlaintextS3EndpointFailsProxyConfigurationWithoutRepeatingTheEndpoint() throws IOException {
        var proxyYaml = proxyYamlWithS3Store("endpointOverride: '" + PLAINTEXT_ENDPOINT_WITH_SECRET + "'");
        var parser = new ConfigParser();

        var failure = assertThrows(RuntimeException.class, () -> parser.parseConfiguration(proxyYaml));

        var rendered = rendered(failure);
        assertTrue(rendered.contains("allowPlaintextEndpoint"), "startup must fail for the plaintext endpoint");
        assertFalse(rendered.contains(ENDPOINT_HOST), "the endpoint must not reach the startup log");
        assertFalse(rendered.contains(ENDPOINT_SECRET), "a credential in the endpoint must not reach the startup log");
    }

    @Test
    void proxyConfigurationAcceptsAPlaintextS3EndpointThatIsExplicitlyAllowed() throws IOException {
        var proxyYaml = proxyYamlWithS3Store("endpointOverride: '" + PLAINTEXT_ENDPOINT_WITH_SECRET
                + "', allowPlaintextEndpoint: true");

        var configuration = new ConfigParser().parseConfiguration(proxyYaml);

        var parsedConfig = assertInstanceOf(ClaimCheckConfig.class,
                configuration.filterDefinitions().getFirst().config());
        var storeConfig = assertInstanceOf(S3ObjectStoreConfig.class, parsedConfig.objectStoreConfig());
        assertTrue(storeConfig.usesPlaintextEndpoint());
    }

    private static String proxyYamlWithS3Store(String storeSettings) throws IOException {
        try (var fixture = ClaimCheckConfigAndFactoryTest.class.getResourceAsStream(S3_STORE_PROXY_YAML)) {
            var template = new String(
                    Objects.requireNonNull(fixture, S3_STORE_PROXY_YAML).readAllBytes(), StandardCharsets.UTF_8);
            return template.replace("${objectStoreConfig}", "{ " + storeSettings + " }");
        }
    }

    private static String rendered(Throwable failure) {
        var text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    @Test
    void unknownPluginNamesFailStartupAndListKnownNames() {
        var context = serviceLoaderContext();
        var factory = new ClaimCheck();

        var badMapping = new ClaimCheckConfig(
                "UnknownMappingSource", null, "InMemoryObjectStore", null, ORDERS_OWNERSHIP, 1024L, 4096L, null, null);
        var mappingEx = assertThrows(
                UnknownPluginInstanceException.class, () -> factory.initialize(context, badMapping));
        assertTrue(mappingEx.getMessage().contains("FileMappingSource"));

        var badStore = new ClaimCheckConfig(
                "FileMappingSource", new FileMappingSourceConfig("/tmp/unused.yaml"),
                "UnknownObjectStore", null, ORDERS_OWNERSHIP, 1024L, 4096L, null, null);
        var storeEx = assertThrows(
                UnknownPluginInstanceException.class, () -> factory.initialize(context, badStore));
        assertTrue(storeEx.getMessage().contains("InMemoryObjectStore"));
    }

    @Test
    void closesMappingSourceWhenObjectStoreInitializationFails() {
        var sourceClosed = new AtomicBoolean(false);
        var context = fakeContext(
                cfg -> stubMappingSource(() -> sourceClosed.set(true)),
                cfg -> {
                    throw new IllegalStateException("object store init failed");
                }
        );

        var config = new ClaimCheckConfig(
                "FakeMapping", null, "FailingStore", null, ORDERS_OWNERSHIP, 1024L, 4096L, null, null);

        assertThrows(IllegalStateException.class, () -> new ClaimCheck().initialize(context, config));
        assertTrue(sourceClosed.get());
    }

    @Test
    void closeReleasesBothResolverAndObjectStoreEvenWhenFirstCloseThrows() {
        var storeClosed = new AtomicBoolean(false);
        var context = fakeContext(
                cfg -> stubMappingSource(() -> {
                    throw new IllegalStateException("mapping source close failed");
                }),
                cfg -> stubObjectStore(() -> storeClosed.set(true))
        );

        var factory = new ClaimCheck();
        var config = new ClaimCheckConfig(
                "FakeMapping", null, "FakeStore", null, ORDERS_OWNERSHIP, 1024L, 4096L, null, null);
        var resources = factory.initialize(context, config);

        assertThrows(IllegalStateException.class, () -> factory.close(resources));
        assertTrue(storeClosed.get());
    }

    @ParameterizedTest
    @CsvSource({
            "0, 500, maxFetchRestoredBytes",
            "-1, 500, maxFetchRestoredBytes",
            "2147483648, 500, maxFetchRestoredBytes",
            "1024, 0, maxFetchRestoredRecords",
            "1024, -1, maxFetchRestoredRecords"
    })
    void rejectsFetchLimitsOutOfRange(long maxBytes, int maxRecords, String property) {
        var rejected = assertThrows(IllegalArgumentException.class, () -> new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ORDERS_OWNERSHIP,
                1024L, 4096L, maxBytes, maxRecords));

        assertTrue(rejected.getMessage().startsWith(property));
    }

    @Test
    void acceptsFetchLimitsBelowTheLargestValueAllowed() {
        var config = new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ORDERS_OWNERSHIP, 1024L, 4096L, 1L, 1);

        assertEquals(new FetchLimits(1L, 1), config.fetchLimits());
    }

    private static ClaimCheckConfig configWith(
            List<TopicOwnership> ownership,
            Long thresholdBytes,
            Long maxValueBytes
    ) {
        return new ClaimCheckConfig(
                "FileMappingSource", null, "InMemoryObjectStore", null, ownership, thresholdBytes, maxValueBytes, null, null);
    }

    private FilterFactoryContext serviceLoaderContext() {
        return new NettyFilterContext(channel.eventLoop(), new ServiceBasedPluginFactoryRegistry());
    }

    private FilterFactoryContext fakeContext(
            MappingSourceFactory<Object> mappingSourceFactory,
            ObjectStoreFactory<Object> objectStoreFactory
    ) {
        return new FilterFactoryContext() {
            @Override
            public FilterDispatchExecutor filterDispatchExecutor() {
                return NettyFilterDispatchExecutor.eventLoopExecutor(channel.eventLoop());
            }

            @Override
            @SuppressWarnings("unchecked")
            public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
                if (pluginClass == MappingSourceFactory.class) {
                    return (P) mappingSourceFactory;
                }
                if (pluginClass == ObjectStoreFactory.class) {
                    return (P) objectStoreFactory;
                }
                throw new UnknownPluginInstanceException("unknown plugin: " + pluginClass.getName());
            }

            @Override
            public <P> Set<String> pluginImplementationNames(Class<P> pluginClass) {
                return Set.of();
            }
        };
    }

    private static MappingSource stubMappingSource(Runnable onClose) {
        return new MappingSource() {
            @Override
            public List<RawStorageMapping> load() {
                return List.of();
            }

            @Override
            public void watch(MappingChangeListener listener) {
            }

            @Override
            public void close() {
                onClose.run();
            }
        };
    }

    private static ObjectStore stubObjectStore(Runnable onClose) {
        return new ObjectStore() {
            @Override
            public CompletionStage<Void> put(StorageTarget target, String objectKey, byte[] value, Duration timeout) {
                return CompletableFuture.completedStage(null);
            }

            @Override
            public CompletionStage<byte[]> get(StorageTarget target, String objectKey, long maxBytes, Duration timeout) {
                return CompletableFuture.completedStage(new byte[0]);
            }

            @Override
            public void close() {
                onClose.run();
            }
        };
    }
}
