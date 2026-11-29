/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.mapping;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.yaml.snakeyaml.LoaderOptions;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tm.claimcheck.spi.MappingChangeListener;
import io.github.tm.claimcheck.spi.MappingSource;
import io.github.tm.claimcheck.spi.MappingSourceException;
import io.github.tm.claimcheck.spi.MappingSourceFactory;
import io.github.tm.claimcheck.spi.RawStorageMapping;

/**
 * Built-in {@link MappingSourceFactory} plugin that reads and watches a YAML file of
 * {@code StorageMapping} resources.
 */
@Plugin(configType = FileMappingSourceConfig.class)
public final class FileMappingSource implements MappingSourceFactory<FileMappingSourceConfig> {

    static final int MAX_FILE_BYTES = 4 * 1024 * 1024;
    private static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(5);

    public FileMappingSource() {
        // Required by ServiceLoader / Kroxylicious plugin discovery.
    }

    @Override
    public MappingSource create(FileMappingSourceConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        return new LiveFileMappingSource(Path.of(config.path()), DEFAULT_POLL_INTERVAL);
    }

    /**
     * Live, configured file-backed {@link MappingSource} holding the configured path and watcher resources.
     */
    static final class LiveFileMappingSource implements MappingSource {

        private static final ObjectMapper YAML_MAPPER = createYamlMapper();
        private static final String EXPECTED_KIND = "StorageMapping";

        private final Path path;
        private final Duration pollInterval;
        private final AtomicBoolean watching = new AtomicBoolean(false);
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final Object pollLock = new Object();

        private ScheduledExecutorService scheduler;
        private byte[] lastDigest;
        private boolean lastReadFailed;

        LiveFileMappingSource(Path path, Duration pollInterval) {
            this.path = Objects.requireNonNull(path, "path");
            Objects.requireNonNull(pollInterval, "pollInterval");
            if (pollInterval.isZero() || pollInterval.isNegative()) {
                throw new IllegalArgumentException("pollInterval must be positive");
            }
            this.pollInterval = pollInterval;
        }

        @Override
        public List<RawStorageMapping> load() {
            synchronized (pollLock) {
                byte[] content = readBoundedBytes(path);
                List<RawStorageMapping> mappings = parseMappings(content);
                lastDigest = sha256(content);
                lastReadFailed = false;
                return mappings;
            }
        }

        @Override
        public void watch(MappingChangeListener listener) {
            Objects.requireNonNull(listener, "listener");
            if (closed.get()) {
                throw new IllegalStateException("mapping source is closed");
            }
            if (!watching.compareAndSet(false, true)) {
                throw new IllegalStateException("mapping source is already watching");
            }

            ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread thread = new Thread(r, "claim-check-mapping-file-watcher");
                thread.setDaemon(true);
                return thread;
            });
            synchronized (pollLock) {
                if (closed.get()) {
                    executor.shutdownNow();
                    return;
                }
                this.scheduler = executor;
            }

            long intervalMillis = Math.max(1L, pollInterval.toMillis());
            executor.scheduleWithFixedDelay(
                    () -> pollForChanges(listener),
                    intervalMillis,
                    intervalMillis,
                    TimeUnit.MILLISECONDS
            );
        }

        void pollForChanges(MappingChangeListener listener) {
            synchronized (pollLock) {
                if (closed.get()) {
                    return;
                }

                byte[] content;
                try {
                    content = readBoundedBytes(path);
                } catch (MappingSourceException e) {
                    if (!lastReadFailed) {
                        lastReadFailed = true;
                        lastDigest = null;
                        listener.onFailure(e);
                    }
                    return;
                }

                byte[] digest = sha256(content);
                if (!lastReadFailed && Arrays.equals(digest, lastDigest)) {
                    return;
                }

                lastDigest = digest;
                lastReadFailed = false;

                try {
                    List<RawStorageMapping> mappings = parseMappings(content);
                    listener.onMappings(mappings);
                } catch (MappingSourceException e) {
                    listener.onFailure(e);
                }
            }
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            ScheduledExecutorService executor;
            synchronized (pollLock) {
                executor = this.scheduler;
                this.scheduler = null;
            }
            if (executor != null) {
                executor.shutdownNow();
            }
        }

        private static byte[] readBoundedBytes(Path path) {
            if (!Files.isRegularFile(path)) {
                throw new MappingSourceException("mapping file does not exist or is not a regular file");
            }
            try (InputStream in = Files.newInputStream(path);
                 ByteArrayOutputStream out = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[8192];
                int total = 0;
                int read;
                while ((read = in.read(buffer)) != -1) {
                    total += read;
                    if (total > MAX_FILE_BYTES) {
                        throw new MappingSourceException("mapping file exceeds maximum size");
                    }
                    out.write(buffer, 0, read);
                }
                return out.toByteArray();
            } catch (MappingSourceException e) {
                throw e;
            } catch (IOException e) {
                // Omit the raw IOException cause so filesystem exceptions cannot expose
                // the configured file path in stack traces or debug logs (ADR 0010).
                throw new MappingSourceException("failed to read mapping file (" + e.getClass().getSimpleName() + ")");
            }
        }

        private static List<RawStorageMapping> parseMappings(byte[] content) {
            if (content.length == 0) {
                return List.of();
            }

            List<RawStorageMapping> result = new ArrayList<>();
            try (var parser = YAML_MAPPER.getFactory().createParser(content);
                 MappingIterator<JsonNode> docs = YAML_MAPPER.readValues(parser, JsonNode.class)) {
                while (docs.hasNextValue()) {
                    JsonNode doc = docs.nextValue();
                    if (doc == null || doc.isNull() || doc.isMissingNode()
                            || (doc.isTextual() && doc.textValue().isEmpty())) {
                        continue;
                    }
                    if (doc.isArray()) {
                        for (JsonNode item : doc) {
                            result.add(toRawMapping(item));
                        }
                    } else if (doc.isObject() && doc.has("items") && doc.get("items").isArray()) {
                        for (JsonNode item : doc.get("items")) {
                            result.add(toRawMapping(item));
                        }
                    } else if (doc.isObject()) {
                        result.add(toRawMapping(doc));
                    } else {
                        throw new MappingSourceException("expected YAML list or StorageMapping object");
                    }
                }
            } catch (MappingSourceException e) {
                throw e;
            } catch (IOException | RuntimeException e) {
                // Omit the raw parser cause so YAML diagnostics cannot expose file contents
                // (such as externalId) in stack traces or debug logs (ADR 0010).
                throw new MappingSourceException("failed to parse mapping YAML (" + e.getClass().getSimpleName() + ")");
            }

            return List.copyOf(result);
        }

        private static RawStorageMapping toRawMapping(JsonNode node) {
            if (node == null || !node.isObject()) {
                throw new MappingSourceException("mapping entry must be a YAML object");
            }

            String kind = optionalText(node, "kind");
            if (kind != null && !EXPECTED_KIND.equals(kind)) {
                throw new MappingSourceException("unsupported mapping resource kind");
            }

            JsonNode metadata = optionalObject(node, "metadata");
            JsonNode spec = optionalObject(node, "spec");

            String namespace = metadata != null ? optionalText(metadata, "namespace") : null;
            String name = metadata != null ? optionalText(metadata, "name") : null;

            List<String> topics = spec != null ? optionalTextList(spec, "topics") : null;
            String bucketName = spec != null ? optionalText(spec, "bucketName") : null;
            String region = spec != null ? optionalText(spec, "region") : null;
            String roleArn = spec != null ? optionalText(spec, "roleArn") : null;
            String externalId = spec != null ? optionalText(spec, "externalId") : null;
            String keyPrefix = spec != null ? optionalText(spec, "keyPrefix") : null;
            Long thresholdBytes = spec != null ? optionalLong(spec, "thresholdBytes") : null;
            String state = spec != null ? optionalText(spec, "state") : null;

            return new RawStorageMapping(
                    namespace,
                    name,
                    topics,
                    bucketName,
                    region,
                    roleArn,
                    externalId,
                    keyPrefix,
                    thresholdBytes,
                    state
            );
        }

        private static JsonNode optionalObject(JsonNode parent, String field) {
            JsonNode child = parent.get(field);
            if (child == null || child.isNull() || child.isMissingNode()) {
                return null;
            }
            if (!child.isObject()) {
                throw new MappingSourceException("field '" + field + "' must be a YAML object");
            }
            return child;
        }

        private static String optionalText(JsonNode parent, String field) {
            JsonNode child = parent.get(field);
            if (child == null || child.isNull() || child.isMissingNode()) {
                return null;
            }
            if (!child.isTextual()) {
                throw new MappingSourceException("field '" + field + "' must be a string");
            }
            return child.textValue();
        }

        private static Long optionalLong(JsonNode parent, String field) {
            JsonNode child = parent.get(field);
            if (child == null || child.isNull() || child.isMissingNode()) {
                return null;
            }
            if (!child.isIntegralNumber() || !child.canConvertToLong()) {
                throw new MappingSourceException("field '" + field + "' must be an integer");
            }
            return child.longValue();
        }

        private static List<String> optionalTextList(JsonNode parent, String field) {
            JsonNode child = parent.get(field);
            if (child == null || child.isNull() || child.isMissingNode()) {
                return null;
            }
            if (!child.isArray()) {
                throw new MappingSourceException("field '" + field + "' must be a list of strings");
            }
            List<String> items = new ArrayList<>(child.size());
            for (JsonNode element : child) {
                if (element == null || !element.isTextual()) {
                    throw new MappingSourceException("field '" + field + "' must contain only strings");
                }
                items.add(element.textValue());
            }
            return List.copyOf(items);
        }

        private static ObjectMapper createYamlMapper() {
            LoaderOptions loaderOptions = new LoaderOptions();
            loaderOptions.setAllowDuplicateKeys(false);
            loaderOptions.setAllowRecursiveKeys(false);
            loaderOptions.setMaxAliasesForCollections(50);
            loaderOptions.setCodePointLimit(MAX_FILE_BYTES);
            YAMLFactory factory = YAMLFactory.builder()
                    .loaderOptions(loaderOptions)
                    .build();
            return new ObjectMapper(factory);
        }

        private static byte[] sha256(byte[] content) {
            try {
                return MessageDigest.getInstance("SHA-256").digest(content);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 algorithm not available", e);
            }
        }
    }
}
