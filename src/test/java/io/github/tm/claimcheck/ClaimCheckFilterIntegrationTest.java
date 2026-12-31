/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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

import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.testing.integration.tester.KroxyliciousConfigUtils;
import io.kroxylicious.testing.integration.tester.KroxyliciousTester;
import io.kroxylicious.testing.integration.tester.KroxyliciousTesters;
import io.kroxylicious.testing.integration.tester.SimpleMetric;
import io.kroxylicious.testing.kafka.api.KafkaCluster;
import io.kroxylicious.testing.kafka.common.KafkaClusterConfig;
import io.kroxylicious.testing.kafka.common.KafkaClusterFactory;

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
    private static final int MAX_FETCH_RESTORED_RECORDS = 3;

    @TempDir
    static Path tempDir;

    private static KafkaCluster cluster;
    private static String storeId;
    private static InMemoryObjectStore.Handle store;
    private static KroxyliciousTester tester;

    @BeforeAll
    static void startClusterAndProxy() throws Exception {
        var mappingFile = tempDir.resolve("mappings.yaml");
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
                MAX_VALUE_BYTES,
                null,
                MAX_FETCH_RESTORED_RECORDS
        );

        var proxyConfig = KroxyliciousConfigUtils.proxy(cluster)
                .addToFilterDefinitions(new NamedFilterDefinition("claim-check", "ClaimCheck", filterConfig))
                .addToDefaultFilters("claim-check")
                .withNewManagement()
                .withBindAddress("127.0.0.1")
                .withPort(freeLoopbackPort())
                .withNewEndpoints()
                .withNewPrometheus()
                .endPrometheus()
                .endEndpoints()
                .endManagement();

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
        var topic = createUniqueTopic("orders.roundtrip");
        var largePayload = filledBytes('L', 4096);
        var smallPayload = filledBytes('S', 256);
        var key = utf8("order-42");
        var headerVal = utf8("v1");

        var largeRecord = new ProducerRecord<>(topic, key, largePayload);
        largeRecord.headers().add(new RecordHeader("schema", headerVal));
        produce(
                largeRecord,
                new ProducerRecord<>(topic, utf8("small"), smallPayload),
                new ProducerRecord<>(topic, utf8("tombstone"), null)
        );

        // Broker directly holds the KRC1 envelope for the large record.
        var directRecords = consumeDirectFromBroker(topic, 3);
        var env = new EnvelopeCodec().decode(directRecords.get(0).value()).orElseThrow();
        assertEquals(largePayload.length, env.originalSize());
        assertEquals(ORDERS_STORAGE_ID, env.storageId());
        assertArrayEquals(ClaimCheckSupport.sha256(largePayload), env.sha256());
        assertArrayEquals(smallPayload, directRecords.get(1).value());
        assertNull(directRecords.get(2).value());

        // First consumer through the proxy receives original bytes, key, and headers.
        var firstConsume = consumeViaProxy(topic, "group-1-" + topic, 3);
        assertArrayEquals(largePayload, firstConsume.get(0).value());
        assertArrayEquals(key, firstConsume.get(0).key());
        assertArrayEquals(headerVal, firstConsume.get(0).headers().lastHeader("schema").value());
        assertArrayEquals(smallPayload, firstConsume.get(1).value());
        assertNull(firstConsume.get(2).value());

        // Second independent consumer group replays the same record and restores identical bytes.
        var secondConsume = consumeViaProxy(topic, "group-2-" + topic, 3);
        assertArrayEquals(largePayload, secondConsume.get(0).value());
        assertArrayEquals(key, secondConsume.get(0).key());
    }

    @Test
    void smallValueThatStartsLikeAnEnvelopeRoundTripsThroughTheProxy() throws Exception {
        var topic = createUniqueTopic("orders.magic");
        var value = utf8("KRC1 is only how this text starts");

        produce(new ProducerRecord<>(topic, utf8("magic"), value));

        assertBrokerHoldsReferenceTo(topic, value);
        assertProxyReturns(topic, value);
    }

    @Test
    void uploadsThatWouldOutlastTheProxyLimitOneByOneRunSideBySide() throws Exception {
        var topic = createUniqueTopic("orders.slow-produce");

        store.slowPuts(Duration.ofSeconds(8));
        var produced = produceOneBatch(topic, 3);
        store.clearFaults();

        assertProxyReturnsInOrder(topic, produced);
    }

    @Test
    void aFetchThatRunsOutOfTimeReturnsWhatIsReadyAndTheRestFollows() throws Exception {
        var topic = createUniqueTopic("orders.slow-fetch");
        var quick = numberedPayload(1);
        var slow = numberedPayload(2);
        produceAsSeparateBatches(topic, quick, slow);
        makeTheDownloadOutlastTheTimeBudget(topic, slow);
        var consumer = subscribeViaProxy(topic, "group-slow-" + topic);

        assertNextRecordIs(quick, consumer);
        store.clearFaults();
        assertNextRecordIs(slow, consumer);
    }

    @Test
    void theProxyPublishesTheFilterMetricsOnItsMetricsEndpoint() throws Exception {
        var topic = createUniqueTopic("orders.metrics");
        produce(new ProducerRecord<>(topic, utf8("k"), filledBytes('M', 4096)));

        var published = scrapeProxyMetrics();

        assertPublishedAboveZero(published, "claim_check_store_call_duration_seconds_count",
                Map.of("operation", "put", "outcome", "success"));
        assertPublished(published, "claim_check_store_call_duration_seconds_bucket",
                Map.of("operation", "get", "outcome", "timeout", "le", "15.0"));
        assertPublished(published, "claim_check_produce_requests_failed_total",
                Map.of("error", "REQUEST_TIMED_OUT"));
        assertPublished(published, "claim_check_fetch_partitions_failed_total",
                Map.of("error", "CORRUPT_MESSAGE"));
        assertPublished(published, "claim_check_fetch_partitions_cut_total",
                Map.of("cause", "time_limit"));
        assertPublished(published, "claim_check_fetch_downloads_timed_out_total", Map.of());
    }

    @Test
    void transientStoreFailureOnFetchRetriesAndSucceedsWithRealJavaConsumer() throws Exception {
        var topic = createUniqueTopic("orders.transient");
        var largePayload = filledBytes('T', 4096);
        produce(new ProducerRecord<>(topic, utf8("k"), largePayload));

        // ADR 0004: UNKNOWN_SERVER_ERROR causes the Java consumer to warn and retry.
        store.failNextGet(ObjectStoreException.Reason.THROTTLED_OR_UNAVAILABLE);
        store.failNextGet(ObjectStoreException.Reason.ACCESS_DENIED);

        var consumed = consumeViaProxy(topic, "group-retry-" + topic, 1);
        assertEquals(1, consumed.size());
        assertArrayEquals(largePayload, consumed.getFirst().value());
    }

    @Test
    void corruptedPayloadAndMissingObjectRaiseKafkaExceptionFromConsumerPoll() throws Exception {
        var topic = createUniqueTopic("orders.corrupt");
        var largePayload = filledBytes('C', 4096);
        produce(new ProducerRecord<>(topic, utf8("k"), largePayload));

        var objectKey = objectKey(topic, largePayload);
        assertTrue(store.contains(ORDERS_BUCKET, objectKey));

        var corrupted = largePayload.clone();
        corrupted[0] = 'X';
        store.corrupt(ORDERS_BUCKET, objectKey, corrupted);
        assertPollRaisesKafkaException(topic, "group-corrupt-" + topic);

        store.clearFaults();
        store.removeObject(ORDERS_BUCKET, objectKey);
        assertPollRaisesKafkaException(topic, "group-missing-" + topic);
    }

    @Test
    void oversizedValueFailsRealProducerWithRecordTooLargeException() throws Exception {
        var topic = createUniqueTopic("orders.oversize");
        var oversize = filledBytes('O', (int) MAX_VALUE_BYTES + 1);
        int putsBefore = store.putCount();

        var producer = tester.producer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 2 * 1024 * 1024)
        );

        var ex = assertThrows(ExecutionException.class,
                () -> producer.send(new ProducerRecord<>(topic, utf8("k"), oversize))
                        .get(10, TimeUnit.SECONDS));
        assertInstanceOf(RecordTooLargeException.class, ex.getCause());
        assertEquals(putsBefore, store.putCount());
    }

    @Test
    void consumerReadsEveryRecordOnceAndInOrderAcrossLimitedFetches() throws Exception {
        var topic = createUniqueTopic("orders.limited", 2);
        var produced = produceAlternatingBetweenTwoPartitions(topic, 24);
        int getsBefore = store.getCount();

        var polls = pollsUntilCount(
                subscribeViaProxy(topic, "group-limited-" + topic), 24, Duration.ofSeconds(30));

        assertEquals(produced, fingerprintsByPartition(polls));
        assertNoPollExceeds(MAX_FETCH_RESTORED_RECORDS, polls);
        assertEquals(24, store.getCount() - getsBefore);
    }

    @Test
    void readCommittedConsumerSkipsAbortedRecordsWhenTransactionsSpanLimitedFetches() throws Exception {
        var topic = createUniqueTopic("orders.transactions");
        var producer = transactionalProducer("limited-" + topic);
        var firstCommitted = commitTransaction(producer, topic, 0);
        abortTransaction(producer, topic, 10);
        var lastCommitted = commitTransaction(producer, topic, 20);
        var committed = Stream.concat(firstCommitted.stream(), lastCommitted.stream()).toList();

        var consumed = pollUntilCount(subscribeReadCommittedViaProxy(topic), committed.size());

        assertEquals(committed, fingerprints(consumed));
    }

    private List<String> produceOneBatch(String topic, int count) throws Exception {
        var producer = tester.producer(
                Serdes.ByteArray(), Serdes.ByteArray(), Map.of(ProducerConfig.LINGER_MS_CONFIG, 1000));
        var payloads = IntStream.range(0, count)
                .mapToObj(ClaimCheckFilterIntegrationTest::numberedPayload)
                .toList();
        var sends = payloads.stream()
                .map(payload -> producer.send(new ProducerRecord<>(topic, utf8("k"), payload)))
                .toList();
        producer.flush();
        for (var send : sends) {
            send.get(30, TimeUnit.SECONDS);
        }
        return payloads.stream().map(ClaimCheckFilterIntegrationTest::fingerprint).toList();
    }

    private static int freeLoopbackPort() throws IOException {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private static List<SimpleMetric> scrapeProxyMetrics() {
        try (var management = tester.getManagementClient()) {
            return management.scrapeMetrics();
        }
    }

    private static void assertPublished(List<SimpleMetric> published, String name, Map<String, String> labels) {
        assertTrue(valueOf(published, name, labels).isPresent(), name + labels + " is not published");
    }

    private static void assertPublishedAboveZero(
            List<SimpleMetric> published, String name, Map<String, String> labels) {
        assertTrue(valueOf(published, name, labels).orElse(0) > 0, name + labels + " has not counted anything");
    }

    private static OptionalDouble valueOf(List<SimpleMetric> published, String name, Map<String, String> labels) {
        return published.stream()
                .filter(metric -> metric.name().equals(name))
                .filter(metric -> metric.labels().entrySet().containsAll(labels.entrySet()))
                .mapToDouble(SimpleMetric::value)
                .findFirst();
    }

    private void produceAsSeparateBatches(String topic, byte[] first, byte[] second) throws Exception {
        produce(
                new ProducerRecord<>(topic, utf8("first"), first),
                new ProducerRecord<>(topic, utf8("second"), second));
    }

    private static void makeTheDownloadOutlastTheTimeBudget(String topic, byte[] value) {
        store.slowGet(ORDERS_BUCKET, objectKey(topic, value), Duration.ofSeconds(60));
    }

    private void assertProxyReturnsInOrder(String topic, List<String> expected) {
        var consumed = consumeViaProxy(topic, "group-slow-" + topic, expected.size());
        assertEquals(expected, fingerprints(consumed));
    }

    private static void assertNextRecordIs(byte[] expected, Consumer<byte[], byte[]> consumer) {
        var polls = pollsUntilCount(consumer, 1, Duration.ofSeconds(40));
        assertArrayEquals(expected, polls.getLast().getFirst().value());
    }

    private static String objectKey(String topic, byte[] value) {
        return "claim-checks/" + topic + "/" + fingerprint(value);
    }

    private Map<Integer, List<String>> produceAlternatingBetweenTwoPartitions(String topic, int count)
            throws Exception {
        var producer = tester.producer(
                Serdes.ByteArray(), Serdes.ByteArray(), Map.of(ProducerConfig.BATCH_SIZE_CONFIG, 0));
        var produced = new HashMap<Integer, List<String>>();
        for (int i = 0; i < count; i++) {
            produced.computeIfAbsent(i % 2, ignored -> new ArrayList<>())
                    .add(sendNumbered(producer, topic, i % 2, i));
        }
        return produced;
    }

    private Producer<byte[], byte[]> transactionalProducer(String transactionalId) {
        var producer = tester.producer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(
                        ProducerConfig.BATCH_SIZE_CONFIG, 0,
                        ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId
                )
        );
        producer.initTransactions();
        return producer;
    }

    private static List<String> commitTransaction(
            Producer<byte[], byte[]> producer, String topic, int firstNumber) throws Exception {
        producer.beginTransaction();
        var sent = sendSevenNumbered(producer, topic, firstNumber);
        producer.commitTransaction();
        return sent;
    }

    private static void abortTransaction(
            Producer<byte[], byte[]> producer, String topic, int firstNumber) throws Exception {
        producer.beginTransaction();
        sendSevenNumbered(producer, topic, firstNumber);
        producer.abortTransaction();
    }

    private static List<String> sendSevenNumbered(
            Producer<byte[], byte[]> producer, String topic, int firstNumber) throws Exception {
        var sent = new ArrayList<String>();
        for (int i = 0; i < 7; i++) {
            sent.add(sendNumbered(producer, topic, 0, firstNumber + i));
        }
        return sent;
    }

    private static String sendNumbered(
            Producer<byte[], byte[]> producer, String topic, int partition, int number) throws Exception {
        var payload = numberedPayload(number);
        producer.send(new ProducerRecord<>(topic, partition, utf8("k"), payload)).get(10, TimeUnit.SECONDS);
        return fingerprint(payload);
    }

    private static Map<Integer, List<String>> fingerprintsByPartition(
            List<List<ConsumerRecord<byte[], byte[]>>> polls) {
        return polls.stream()
                .flatMap(List::stream)
                .collect(Collectors.groupingBy(
                        ConsumerRecord::partition,
                        Collectors.mapping(record -> fingerprint(record.value()), Collectors.toList())));
    }

    private static List<String> fingerprints(List<ConsumerRecord<byte[], byte[]>> records) {
        return records.stream().map(record -> fingerprint(record.value())).toList();
    }

    private static void assertNoPollExceeds(int limit, List<List<ConsumerRecord<byte[], byte[]>>> polls) {
        int largestPoll = polls.stream().mapToInt(List::size).max().orElse(0);
        assertTrue(largestPoll <= limit, "one fetch restored " + largestPoll + " records");
    }

    private void assertBrokerHoldsReferenceTo(String topic, byte[] value) {
        var stored = consumeDirectFromBroker(topic, 1).getFirst().value();
        var reference = new EnvelopeCodec().decode(stored).orElseThrow();
        assertArrayEquals(ClaimCheckSupport.sha256(value), reference.sha256());
    }

    private void assertProxyReturns(String topic, byte[] value) {
        assertArrayEquals(value, consumeViaProxy(topic, "group-magic-" + topic, 1).getFirst().value());
    }

    private String createUniqueTopic(String prefix) throws Exception {
        return createUniqueTopic(prefix, 1);
    }

    private String createUniqueTopic(String prefix, int partitions) throws Exception {
        var topic = prefix + "." + UUID.randomUUID().toString().substring(0, 8);
        tester.admin().createTopics(List.of(new NewTopic(topic, partitions, (short) 1)))
                .all().get(10, TimeUnit.SECONDS);
        return topic;
    }

    @SafeVarargs
    private void produce(ProducerRecord<byte[], byte[]>... records) throws Exception {
        var producer = tester.producer(Serdes.ByteArray(), Serdes.ByteArray(), Map.of());
        for (var record : records) {
            producer.send(record).get(10, TimeUnit.SECONDS);
        }
        producer.flush();
    }

    private Consumer<byte[], byte[]> subscribeViaProxy(String topic, String groupId) {
        var consumer = tester.consumer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(
                        ConsumerConfig.GROUP_ID_CONFIG, groupId,
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
                )
        );
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private List<ConsumerRecord<byte[], byte[]>> consumeViaProxy(String topic, String groupId, int expectedCount) {
        return pollUntilCount(subscribeViaProxy(topic, groupId), expectedCount);
    }

    private void assertPollRaisesKafkaException(String topic, String groupId) {
        var consumer = subscribeViaProxy(topic, groupId);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        KafkaException observed = null;
        while (System.nanoTime() < deadline && observed == null) {
            try {
                var batch = consumer.poll(Duration.ofMillis(500));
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

    private Consumer<byte[], byte[]> subscribeReadCommittedViaProxy(String topic) {
        var consumer = tester.consumer(
                Serdes.ByteArray(),
                Serdes.ByteArray(),
                Map.of(
                        ConsumerConfig.GROUP_ID_CONFIG, "group-committed-" + topic,
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                        ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"
                )
        );
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private static List<ConsumerRecord<byte[], byte[]>> pollUntilCount(
            Consumer<byte[], byte[]> consumer, int expectedCount) {
        return pollsUntilCount(consumer, expectedCount, Duration.ofSeconds(15)).stream()
                .flatMap(List::stream)
                .toList();
    }

    private static List<List<ConsumerRecord<byte[], byte[]>>> pollsUntilCount(
            Consumer<byte[], byte[]> consumer, int expectedCount, Duration timeout) {
        var polls = new ArrayList<List<ConsumerRecord<byte[], byte[]>>>();
        int collected = 0;
        long deadline = System.nanoTime() + timeout.toNanos();
        while (collected < expectedCount && System.nanoTime() < deadline) {
            var poll = new ArrayList<ConsumerRecord<byte[], byte[]>>();
            consumer.poll(Duration.ofMillis(250)).forEach(poll::add);
            collected += poll.size();
            polls.add(poll);
        }
        assertEquals(expectedCount, collected, "timed out waiting for expected Kafka records");
        return polls;
    }

    private static byte[] numberedPayload(int number) {
        var bytes = filledBytes('N', 4096);
        bytes[0] = (byte) number;
        return bytes;
    }

    private static String fingerprint(byte[] value) {
        return HexFormat.of().formatHex(ClaimCheckSupport.sha256(value));
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] filledBytes(char ch, int length) {
        var bytes = new byte[length];
        Arrays.fill(bytes, (byte) ch);
        return bytes;
    }
}
