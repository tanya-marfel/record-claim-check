/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import io.netty.channel.embedded.EmbeddedChannel;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.ServiceBasedPluginFactoryRegistry;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.internal.filter.NettyFilterContext;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.MappingSourceException;
import io.github.tm.claimcheck.spi.MappingSourceFactory;
import io.github.tm.claimcheck.spi.RawStorageMapping;

import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_EXTERNAL_ID;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_NAMESPACE;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ORDERS_STORAGE_ID;
import static io.github.tm.claimcheck.mapping.MappingFixtures.ordersOwnership;
import static io.github.tm.claimcheck.mapping.MappingFixtures.paymentsOwnership;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileMappingSourceTest {

    private static final String DOCUMENTED_YAML_LIST = """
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
                thresholdBytes: 1048576
                state: active
            - apiVersion: claimcheck.example.com/v1alpha1
              kind: StorageMapping
              metadata:
                name: payments-archive
                namespace: team-payments
              spec:
                topics:
                  - payments.*
                bucketName: example-claim-checks-payments
                region: us-east-1
                roleArn: arn:aws:iam::444455556666:role/claim-check/payments
                state: readOnly
            """;

    @TempDir
    Path tempDir;

    @Test
    void loadsYamlListOfStorageMappings() throws IOException {
        Path file = writeYaml("mappings.yaml", DOCUMENTED_YAML_LIST);
        var factory = new FileMappingSource();

        try (MappingSource source = factory.create(new FileMappingSourceConfig(file.toString()))) {
            List<RawStorageMapping> mappings = source.load();

            assertEquals(2, mappings.size());

            RawStorageMapping first = mappings.get(0);
            assertEquals(ORDERS_NAMESPACE, first.namespace());
            assertEquals(ORDERS_STORAGE_ID, first.name());
            assertEquals(List.of("orders.large"), first.topics());
            assertEquals("example-claim-checks-orders", first.bucketName());
            assertEquals("eu-west-1", first.region());
            assertEquals("arn:aws:iam::111122223333:role/claim-check/orders", first.roleArn());
            assertEquals(ORDERS_EXTERNAL_ID, first.externalId());
            assertEquals("claim-checks/", first.keyPrefix());
            assertEquals(1_048_576L, first.thresholdBytes());
            assertEquals("active", first.state());

            RawStorageMapping second = mappings.get(1);
            assertEquals("team-payments", second.namespace());
            assertEquals("payments-archive", second.name());
            assertEquals(List.of("payments.*"), second.topics());
            assertNull(second.externalId());
            assertNull(second.keyPrefix());
            assertNull(second.thresholdBytes());
            assertEquals("readOnly", second.state());
        }
    }

    @Test
    void loadsMultiDocumentYamlAndKubernetesItemsListAndEmptyFile() throws IOException {
        Path multiDoc = writeYaml("multi.yaml", """
                apiVersion: claimcheck.example.com/v1alpha1
                kind: StorageMapping
                metadata:
                  name: orders-one
                  namespace: team-orders
                spec:
                  topics: ["orders.one"]
                  bucketName: example-claim-checks-one
                  region: eu-west-1
                  roleArn: arn:aws:iam::111122223333:role/claim-check/one
                ---
                apiVersion: claimcheck.example.com/v1alpha1
                kind: StorageMapping
                metadata:
                  name: orders-two
                  namespace: team-orders
                spec:
                  topics: ["orders.two"]
                  bucketName: example-claim-checks-two
                  region: eu-west-1
                  roleArn: arn:aws:iam::111122223333:role/claim-check/two
                ---
                """);

        Path k8sList = writeYaml("list.yaml", """
                apiVersion: claimcheck.example.com/v1alpha1
                kind: StorageMappingList
                items:
                  - kind: StorageMapping
                    metadata:
                      name: orders-item
                      namespace: team-orders
                    spec:
                      topics: ["orders.item"]
                      bucketName: example-claim-checks-item
                      region: eu-west-1
                      roleArn: arn:aws:iam::111122223333:role/claim-check/item
                """);

        Path empty = writeYaml("empty.yaml", "# no mappings configured yet\n");

        var factory = new FileMappingSource();
        try (MappingSource s1 = factory.create(new FileMappingSourceConfig(multiDoc.toString()));
             MappingSource s2 = factory.create(new FileMappingSourceConfig(k8sList.toString()));
             MappingSource s3 = factory.create(new FileMappingSourceConfig(empty.toString()))) {
            assertEquals(List.of("orders-one", "orders-two"),
                    s1.load().stream().map(RawStorageMapping::name).toList());
            assertEquals(List.of("orders-item"),
                    s2.load().stream().map(RawStorageMapping::name).toList());
            assertTrue(s3.load().isEmpty());
        }
    }

    @Test
    void invalidMappingInFileIsRejectedPerEntryWithoutBlockingValidMappings() throws IOException {
        Path file = writeYaml("mixed.yaml", """
                - kind: StorageMapping
                  metadata:
                    name: orders-valid
                    namespace: team-orders
                  spec:
                    topics: ["orders.large"]
                    bucketName: example-claim-checks-orders
                    region: eu-west-1
                    roleArn: arn:aws:iam::111122223333:role/claim-check/orders
                - kind: StorageMapping
                  metadata:
                    name: orders-invalid-arn
                    namespace: team-orders
                  spec:
                    topics: ["orders.broken"]
                    bucketName: example-claim-checks-broken
                    region: eu-west-1
                    roleArn: not-a-role-arn
                """);

        var factory = new FileMappingSource();
        try (var resolver = new StorageResolver(
                factory.create(new FileMappingSourceConfig(file.toString())),
                List.of(ordersOwnership()))) {
            var found = assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.large"));
            assertEquals("orders-valid", found.mapping().name());
            assertInstanceOf(ProduceResolution.Unmapped.class, resolver.resolveForProduce("orders.broken"));
            assertEquals(1, resolver.currentSnapshot().rejectedMappings().size());
        }
    }

    @Test
    void failsStartupWhenMappingFileIsMissingOrUnparseable() throws IOException {
        Path missing = tempDir.resolve("does-not-exist.yaml");
        Path brokenYaml = writeYaml("broken.yaml", ":\n  - [\n    externalId: super-secret-external-id");
        Path duplicateKey = writeYaml("dup.yaml", """
                - kind: StorageMapping
                  metadata:
                    name: orders-dup
                    namespace: team-orders
                  spec:
                    topics: ["orders.large"]
                    bucketName: example-claim-checks-orders
                    region: eu-west-1
                    roleArn: arn:aws:iam::111122223333:role/claim-check/one
                    roleArn: arn:aws:iam::111122223333:role/claim-check/two
                """);
        Path wrongKind = writeYaml("wrong-kind.yaml", """
                apiVersion: v1
                kind: ConfigMap
                metadata:
                  name: not-a-mapping
                """);
        Path wrongFieldType = writeYaml("wrong-type.yaml", """
                - kind: StorageMapping
                  metadata:
                    name: orders-bad-threshold
                    namespace: team-orders
                  spec:
                    topics: ["orders.large"]
                    bucketName: example-claim-checks-orders
                    region: eu-west-1
                    roleArn: arn:aws:iam::111122223333:role/claim-check/orders
                    thresholdBytes: "not-a-number"
                """);

        var factory = new FileMappingSource();

        MappingSourceException missingEx = assertThrows(MappingSourceException.class, () -> {
            try (var source = factory.create(new FileMappingSourceConfig(missing.toString()))) {
                new StorageResolver(source, List.of(ordersOwnership())).close();
            }
        });
        assertFalse(missingEx.getMessage().contains(missing.toString()));

        MappingSourceException dirEx = assertThrows(MappingSourceException.class, () -> {
            try (var source = factory.create(new FileMappingSourceConfig(tempDir.toString()))) {
                source.load();
            }
        });
        assertFalse(dirEx.getMessage().contains(tempDir.toString()));

        MappingSourceException brokenEx = assertThrows(MappingSourceException.class, () -> {
            try (var source = factory.create(new FileMappingSourceConfig(brokenYaml.toString()))) {
                source.load();
            }
        });
        assertNull(brokenEx.getCause());
        String brokenTrace = stackTraceOf(brokenEx);
        assertFalse(brokenTrace.contains("super-secret-external-id"));
        assertFalse(brokenTrace.contains(brokenYaml.toString()));

        Path scalarRoot = writeYaml("scalar.yaml", "just-a-string\n");

        for (Path invalid : List.of(duplicateKey, wrongKind, wrongFieldType, scalarRoot)) {
            assertThrows(MappingSourceException.class, () -> {
                try (var source = factory.create(new FileMappingSourceConfig(invalid.toString()))) {
                    source.load();
                }
            });
        }
    }

    @Test
    void omitsFilesystemCauseWhenRegularFileCannotBeRead() throws IOException {
        Path unreadable = writeYaml("secret-mappings-path.yaml", DOCUMENTED_YAML_LIST);
        try {
            Files.setPosixFilePermissions(unreadable, Set.of());
        } catch (UnsupportedOperationException e) {
            Assumptions.abort("POSIX file permissions not supported on this filesystem");
        }
        try {
            Assumptions.assumeFalse(Files.isReadable(unreadable), "file remains readable (e.g. running as root)");
            var factory = new FileMappingSource();
            MappingSourceException ex = assertThrows(MappingSourceException.class, () -> {
                try (var source = factory.create(new FileMappingSourceConfig(unreadable.toString()))) {
                    source.load();
                }
            });
            assertNull(ex.getCause());
            String trace = stackTraceOf(ex);
            assertFalse(trace.contains("secret-mappings-path.yaml"));
            assertFalse(trace.contains(tempDir.toString()));
        } finally {
            Files.setPosixFilePermissions(unreadable, PosixFilePermissions.fromString("rw-------"));
        }
    }

    @Test
    void rejectsNonRegularFileWithoutBlocking() throws Exception {
        Path fifo = tempDir.resolve("mappings.fifo");
        Process process;
        try {
            process = new ProcessBuilder("mkfifo", fifo.toString()).start();
        } catch (IOException e) {
            Assumptions.abort("mkfifo is not available on this platform");
            return;
        }
        Assumptions.assumeTrue(process.waitFor(5, TimeUnit.SECONDS) && process.exitValue() == 0,
                "mkfifo failed to create FIFO");

        var factory = new FileMappingSource();
        MappingSourceException ex = assertThrows(MappingSourceException.class, () -> {
            try (var source = factory.create(new FileMappingSourceConfig(fifo.toString()))) {
                source.load();
            }
        });
        assertFalse(stackTraceOf(ex).contains(fifo.toString()));
    }

    @Test
    void rejectsMappingFileExceedingMaximumSize() throws IOException {
        Path huge = tempDir.resolve("huge.yaml");
        byte[] oversize = new byte[FileMappingSource.MAX_FILE_BYTES + 1];
        java.util.Arrays.fill(oversize, (byte) ' ');
        Files.write(huge, oversize);

        try (var source = new FileMappingSource.LiveFileMappingSource(huge, Duration.ofSeconds(5))) {
            assertThrows(MappingSourceException.class, source::load);
        }
    }

    @Test
    void reloadsAtomicallyOnFileChangeAndKeepsLastGoodSnapshotOnReloadError() throws Exception {
        Path file = writeYaml("live.yaml", DOCUMENTED_YAML_LIST);
        var failureLatch = new CountDownLatch(1);
        var rawSource = new FileMappingSource.LiveFileMappingSource(file, Duration.ofMillis(20));
        MappingSource observedSource = new MappingSource() {
            @Override
            public List<RawStorageMapping> load() {
                return rawSource.load();
            }

            @Override
            public void watch(MappingChangeListener listener) {
                rawSource.watch(new MappingChangeListener() {
                    @Override
                    public void onMappings(List<RawStorageMapping> mappings) {
                        listener.onMappings(mappings);
                    }

                    @Override
                    public void onFailure(Throwable cause) {
                        listener.onFailure(cause);
                        failureLatch.countDown();
                    }
                });
            }

            @Override
            public void close() {
                rawSource.close();
            }
        };

        try (var resolver = new StorageResolver(observedSource, List.of(ordersOwnership(), paymentsOwnership()))) {
            assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.large"));

            // Write broken YAML -> watcher delivers onFailure, last good snapshot stays active.
            writeYaml("live.yaml", "not: [valid: yaml");
            assertTrue(failureLatch.await(3, TimeUnit.SECONDS));

            var stillGood = assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.large"));
            assertEquals(ORDERS_STORAGE_ID, stillGood.mapping().name());

            // Replace file with an updated mapping -> watcher picks it up and swaps snapshot.
            writeYaml("live.yaml", """
                    - kind: StorageMapping
                      metadata:
                        name: orders-v2
                        namespace: team-orders
                      spec:
                        topics: ["orders.v2"]
                        bucketName: example-claim-checks-orders-v2
                        region: eu-west-1
                        roleArn: arn:aws:iam::111122223333:role/claim-check/orders-v2
                    """);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline) {
                if (resolver.resolveForProduce("orders.v2") instanceof ProduceResolution.Found) {
                    break;
                }
                Thread.sleep(20);
            }

            var updated = assertInstanceOf(ProduceResolution.Found.class, resolver.resolveForProduce("orders.v2"));
            assertEquals("orders-v2", updated.mapping().name());
            assertInstanceOf(ProduceResolution.Unmapped.class, resolver.resolveForProduce("orders.large"));
        }
    }

    @Test
    void detectsKubernetesStyleSymlinkSwapAndRecoversAfterDeletion() throws Exception {
        Path v1 = writeYaml("v1.yaml", DOCUMENTED_YAML_LIST);
        Path v2 = writeYaml("v2.yaml", """
                - kind: StorageMapping
                  metadata:
                    name: orders-swapped
                    namespace: team-orders
                  spec:
                    topics: ["orders.swapped"]
                    bucketName: example-claim-checks-swapped
                    region: eu-west-1
                    roleArn: arn:aws:iam::111122223333:role/claim-check/swapped
                """);
        Path link = tempDir.resolve("mappings.yaml");
        Files.createSymbolicLink(link, v1);

        var updates = new CopyOnWriteArrayList<List<RawStorageMapping>>();
        var failures = new CopyOnWriteArrayList<Throwable>();
        var swapLatch = new CountDownLatch(1);
        var deleteLatch = new CountDownLatch(1);
        var recoverLatch = new CountDownLatch(1);

        try (var source = new FileMappingSource.LiveFileMappingSource(link, Duration.ofMillis(20))) {
            assertEquals(2, source.load().size());

            source.watch(new MappingChangeListener() {
                @Override
                public void onMappings(List<RawStorageMapping> mappings) {
                    updates.add(mappings);
                    if (mappings.size() == 1 && "orders-swapped".equals(mappings.getFirst().name())) {
                        swapLatch.countDown();
                    }
                    if (mappings.size() == 2) {
                        recoverLatch.countDown();
                    }
                }

                @Override
                public void onFailure(Throwable cause) {
                    failures.add(cause);
                    deleteLatch.countDown();
                }
            });

            // Atomically swap symlink (like Kubernetes ConfigMap ..data projection).
            Path tmpLink = tempDir.resolve("mappings.yaml.tmp");
            Files.createSymbolicLink(tmpLink, v2);
            Files.move(tmpLink, link, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

            assertTrue(swapLatch.await(3, TimeUnit.SECONDS));

            // Delete symlink -> failure reported once.
            Files.delete(link);
            assertTrue(deleteLatch.await(3, TimeUnit.SECONDS));
            assertFalse(failures.isEmpty());

            // Recreate symlink pointing back to original v1 -> recovers even with identical original bytes.
            Files.createSymbolicLink(link, v1);
            assertTrue(recoverLatch.await(3, TimeUnit.SECONDS));
            assertEquals(2, updates.getLast().size());
        }
    }

    @Test
    void enforcesConfigAndLifecycleInvariants() throws IOException {
        Path file = writeYaml("lifecycle.yaml", "[]\n");
        var factory = new FileMappingSource();

        assertThrows(IllegalArgumentException.class, () -> factory.create(null));
        assertFalse(new FileMappingSourceConfig(file.toString()).toString().contains(file.toString()));

        try (var source = new FileMappingSource.LiveFileMappingSource(file, Duration.ofSeconds(5))) {
            MappingChangeListener noop = new MappingChangeListener() {
                @Override
                public void onMappings(List<RawStorageMapping> mappings) {
                }

                @Override
                public void onFailure(Throwable cause) {
                }
            };
            source.watch(noop);
            assertThrows(IllegalStateException.class, () -> source.watch(noop));
            source.close();
            source.close(); // idempotent
            assertThrows(IllegalStateException.class, () -> source.watch(noop));
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "   " })
    void configRejectsBlankPath(String path) {
        assertThrows(IllegalArgumentException.class, () -> new FileMappingSourceConfig(path));
    }

    @Test
    void loadsFileMappingSourceThroughKroxyliciousPluginMechanism() throws IOException {
        Path file = writeYaml("plugin.yaml", DOCUMENTED_YAML_LIST);
        var channel = new EmbeddedChannel();
        try {
            var registry = new ServiceBasedPluginFactoryRegistry();
            FilterFactoryContext context = new NettyFilterContext(channel.eventLoop(), registry);

            assertTrue(context.pluginImplementationNames(MappingSourceFactory.class)
                    .contains("FileMappingSource"));

            MappingSourceFactory<?> bySimpleName =
                    context.pluginInstance(MappingSourceFactory.class, "FileMappingSource");
            MappingSourceFactory<?> byFqcn =
                    context.pluginInstance(MappingSourceFactory.class, FileMappingSource.class.getName());

            assertInstanceOf(FileMappingSource.class, bySimpleName);
            assertInstanceOf(FileMappingSource.class, byFqcn);

            var configParser = new ConfigParser();
            assertEquals(FileMappingSourceConfig.class,
                    configParser.pluginFactory(MappingSourceFactory.class).configType("FileMappingSource"));

            UnknownPluginInstanceException unknown = assertThrows(
                    UnknownPluginInstanceException.class,
                    () -> context.pluginInstance(MappingSourceFactory.class, "NoSuchMappingSource")
            );
            assertTrue(unknown.getMessage().contains("FileMappingSource"));

            FileMappingSource fileSourceFactory = (FileMappingSource) bySimpleName;
            try (MappingSource source = fileSourceFactory.create(new FileMappingSourceConfig(file.toString()))) {
                assertEquals(2, source.load().size());
            }
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private Path writeYaml(String name, String content) throws IOException {
        Path file = tempDir.resolve(name);
        Files.writeString(file, content, StandardCharsets.UTF_8);
        return file;
    }

    private static String stackTraceOf(Throwable throwable) {
        var sw = new StringWriter();
        throwable.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }
}
