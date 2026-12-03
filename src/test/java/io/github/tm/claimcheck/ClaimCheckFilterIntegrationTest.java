/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.kroxylicious.proxy.config.ConfigurationBuilder;
import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils;
import io.kroxylicious.testing.integration.tester.KroxyliciousTester;
import io.kroxylicious.testing.integration.tester.KroxyliciousTesters;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.common.KafkaClusterConfig;
import io.kroxylicious.testing.kafka.common.KafkaClusterFactory;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;
import io.github.tm.claimcheck.mapping.FileMappingSourceConfig;
import io.github.tm.claimcheck.mapping.TopicOwnership;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.store.InMemoryObjectStore;
import io.github.tm.claimcheck.store.InMemoryObjectStoreConfig;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClaimCheckFilterIntegrationTest {

    private static final String ORDERS_BUCKET = "example-claim-checks-orders";
    private static final String ORDERS_STORAGE_ID = "orders-large-payloads";
    private static final long THRESHOLD_BYTES = 1024L;
    private static final long MAX_VALUE_BYTES = 65_536L;

    @TempDir
    static Path tempDir;

    private static KafkaCluster cluster;
    private static Path mappingFile;
    private static String storeId;
    private static InMemoryObjectStore.Handle store;
    private static KroxyliciousTester tester;

    @BeforeAll
    static void startClusterAndProxy() throws Exception {
        mappingFile = tempDir.resolve("mappings.yaml");
        Files.writeString(mappingFile, """
                - apiVersion: claimcheck.example.com/v1alpha1
                  kind: StorageMapping
                  metadata:
                    name: orders-large-payloads
                    namespace: team-orders
                  spec:
                    topics: ["orders.*"]
                    bucketName: example-claim-checks-orders
                    region: eu-west-1
                    roleArn: arn:aws:iam::111122223333:role/claim-check/orders
                    externalId: example-external-id-change-me
                    keyPrefix: claim-checks/
                    thresholdBytes: 1024
                    state: active
                """, StandardCharsets.UTF_8);

        storeId = "integration-test-" + UUID.randomUUID();
        store = InMemoryObjectStore.register(storeId);

        cluster = KafkaClusterFactory.create(KafkaClusterConfig.builder().build());
        cluster.start();

        var filterConfig = new ClaimCheckConfig(
                "FileMappingSource",
                new FileMappingSourceConfig(mappingFile.toString()),
                "InMemoryObjectStore",
                new InMemoryObjectStoreConfig(storeId),
                List.of(new TopicOwnership("team-orders", List.of("orders.*"))),
                THRESHOLD_BYTES,
                MAX_VALUE_BYTES
        );

        ConfigurationBuilder proxyConfig = KroxyliciousConfigUtils.proxy(cluster)
                .addToFilterDefinitions(new NamedFilterDefinition("claim-check", "ClaimCheck", filterConfig))
                .addToDefaultFilters("claim-check");

        tester = KroxyliciousTesters.kroxyliciousTester(proxyConfig);
    }

    @AfterEach
    void resetFaults() {
        if (store != null) {
            store.clearFaults();
        }
    }

    @AfterAll
    static void stopClusterAndProxy() throws Exception {
        if (tester != null) {
            tester.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        InMemoryObjectStore.unregister(storeId);
    }

    @Test
    void offloadsLargeRecordStoresEnvelopeOnBrokerAndRestoresOnRepeatedConsumes() throws Exception {
        String topic = "orders.roundtrip." + UUID.randomUUID().toString().substring(0, 8);
        createTopic(topic);

        byte[] largePayload = filledBytes('L', 4096);
        byte[] smallPayload = filledBytes('S', 256);
        byte[] key = "order-42".getBytes(StandardCharsets.UTF_8);
        byte[] headerVal = "v1".getBytes(StandardCharsets.UTF_8);

        Producer<byte[], byte[]> producer = tester.producer(Serdes.ByteArray(), Serdes.ByteArray(), Map.of());
        var largeRecord = new ProducerRecord<>(topic, key, largePayload);
        largeRecord.headers().add(new RecordHeader("schema", headerVal));
        producer.send(largeRecord).get(10, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(topic, "small".getBytes(StandardCharsets.UTF_8), smallPayload))
                .get(10, TimeUnit.SECONDS);
        producer.send(new ProducerRecord<>(topic, "tombstone".getBytes(StandardCharsets.UTF_8), null))
                .get(10, TimeUnit.SECONDS);
        producer.flush();

        // 1. Broker directly holds the KRC1 envelope for the large record.
        List<ConsumerRecord<byte[], byte[]>> directRecords = consumeDirectFromBroker(topic, 3);
        var codec = new EnvelopeCodec();
        ClaimCheckEnvelope env = codec.decode(directRecords.get(0).value()).orElseThrow();
        assertEquals(largePayload.length, env.originalSize());
        assertEquals(ORDERS_STORAGE_ID, env.storageId());
        assertArrayEquals(ClaimCheckFilter.sha256(largePayload), env.sha256());
        assertArrayEquals(smallPayload, directRecords.get(1).value());
        assertNull(directRecords.get(2).value());

        // 2. First consumer through the proxy receives original bytes, key, and headers.
        List<ConsumerRecord<byte[], byte[]>> firstConsume = consumeViaProxy(topic, "group-1-" + topic, 3);
        assertArrayEquals(largePayload, firstConsume.get(0).value());
        assertArrayEquals(key, firstConsume.get(0).key());
        assertArrayEquals(headerVal, firstConsume.get(0).headers().lastHeader("schema").value());
        assertArrayEquals(smallPayload, firstConsume.get(1).value());
        assertNull(firstConsume.get(2).value());

        // 3. Second independent consumer group replays the same record and restores identical bytes.
        List<ConsumerRecord<byte[], byte[]>> secondConsume = consumeViaProxy(topic, "group-2-" + topic, 3);
        assertArrayEquals(largePayload, secondConsume.get(0).value());
        assertArrayEquals(key, secondConsume.get(0).key());
    }

    @Test
    void transientStoreFailureOnFetchRetriesAndSucceedsWithRealJavaConsumer() throws Exception {
        String topic = "orders.transient." + UUID.randomUUID().toString().substring(0, 8);
        createTopic(topic);

        byte[] largePayload = filledBytes('T', 4096);
        Producer<byte[], byte[]> producer = tester.producer(Serdes.ByteArray(), Serdes.ByteArray(), Map.of());
        producer.send(new ProducerRecord<>(topic, "k".getBytes(StandardCharsets.UTF_8), largePayload))
                .get(10, TimeUnit.SECONDS);
        producer.flush();

        // Inject transient store failures (ADR 0004: UNKNOWN_SERVER_ERROR -> Java consumer warns and retries).
        store.failNextGet(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE);
        store.failNextGet(ObjectStoreException.Reason.ACCESS_DENIED);

        List<ConsumerRecord<byte[], byte[]>> consumed = consumeViaProxy(topic, "group-retry-" + topic, 1);
        assertEquals(1, consumed.size());
        assertArrayEquals(largePayload, consumed.getFirst().value());
    }

    @Test
    void corruptedPayloadAndMissingObjectRaiseKafkaExceptionFromConsumerPoll() throws Exception {
        String topic = "orders.corrupt." + UUID.randomUUID().toString().substring(0, 8);
        createTopic(topic);

        byte[] largePayload = filledBytes('C', 4096);
        Producer<byte[], byte[]> producer = tester.producer(Serdes.ByteArray(), Serdes.ByteArray(), Map.of());
        producer.send(new ProducerRecord<>(topic, "k".getBytes(StandardCharsets.UTF_8), largePayload))
                .get(10, TimeUnit.SECONDS);
        producer.flush();

        String objectKey = "claim-checks/" + topic + "/"
                + java.util.HexFormat.of().formatHex(ClaimCheckFilter.sha256(largePayload));
        assertTrue(store.contains(ORDERS_BUCKET, objectKey));

        // 1. Corrupt payload -> CORRUPT_MESSAGE -> real Java consumer raises KafkaException from poll().
        byte[] corrupted = largePayload.clone();
        corrupted[0] = 'X';
        store.corrupt(ORDERS_BUCKET, objectKey, corrupted);

        assertPollRaisesKafkaException(topic, "group-corrupt-" + topic);

        // 2. Missing object (404 / NOT_FOUND) -> CORRUPT_MESSAGE -> real Java consumer raises KafkaException.
        store.clearFaults();
        store.removeObject(ORDERS_BUCKET, objectKey);

        assertPollRaisesKafkaException(topic, "group-missing-" + topic);
    }

    @Test
    void oversizedValueFailsRealProducerWithRecordTooLargeException() throws Exception {
        String topic = "orders.oversize." + UUID.randomUUID().toString().substring(0, 8);
        createTopic(topic);

        byte[] oversize = filledBytes('O', (int) MAX_VALUE_BYTES + 1);
        int putsBefore = store.putCount();

        Producer<byte[], byte[]> producer = tester.producer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 2 * 1024 * 1024)
        );

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> producer.send(new ProducerRecord<>(topic, "k".getBytes(StandardCharsets.UTF_8), oversize))
                        .get(10, TimeUnit.SECONDS));
        assertInstanceOf(RecordTooLargeException.class, ex.getCause());
        assertEquals(putsBefore, store.putCount());
    }

    private void createTopic(String topic) throws Exception {
        tester.admin().createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                .all().get(10, TimeUnit.SECONDS);
    }

    private List<ConsumerRecord<byte[], byte[]>> consumeViaProxy(String topic, String groupId, int expectedCount) {
        Consumer<byte[], byte[]> consumer = tester.consumer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(
                        ConsumerConfig.GROUP_ID_CONFIG, groupId,
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
                )
        );
        consumer.subscribe(List.of(topic));
        return pollUntilCount(consumer, expectedCount);
    }

    private void assertPollRaisesKafkaException(String topic, String groupId) {
        Consumer<byte[], byte[]> consumer = tester.consumer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(
                        ConsumerConfig.GROUP_ID_CONFIG, groupId,
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
                )
        );
        consumer.subscribe(List.of(topic));

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        KafkaException observed = null;
        while (System.nanoTime() < deadline && observed == null) {
            try {
                ConsumerRecords<byte[], byte[]> batch = consumer.poll(Duration.ofMillis(500));
                assertEquals(0, batch.count(), "corrupted or missing object must never return envelope bytes");
            } catch (KafkaException e) {
                observed = e;
            }
        }
        assertTrue(observed != null, "expected KafkaException from Consumer.poll() on CORRUPT_MESSAGE");
    }

    private List<ConsumerRecord<byte[], byte[]>> consumeDirectFromBroker(String topic, int expectedCount) {
        var props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "direct-" + topic);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        try (var directConsumer = new KafkaConsumer<byte[], byte[]>(props)) {
            directConsumer.subscribe(List.of(topic));
            return pollUntilCount(directConsumer, expectedCount);
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> pollUntilCount(
            Consumer<byte[], byte[]> consumer, int expectedCount) {
        List<ConsumerRecord<byte[], byte[]>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (collected.size() < expectedCount && System.nanoTime() < deadline) {
            ConsumerRecords<byte[], byte[]> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<byte[], byte[]> rec : records) {
                collected.add(rec);
            }
        }
        assertEquals(expectedCount, collected.size(), "timed out waiting for expected Kafka records");
        return collected;
    }

    private static byte[] filledBytes(char ch, int length) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, (byte) ch);
        return bytes;
    }
}
