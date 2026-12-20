/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;

import static io.github.tm.claimcheck.e2e.E2eKafka.MIB;
import static io.github.tm.claimcheck.e2e.KindEnvironment.BROKER_BOOTSTRAP;
import static io.github.tm.claimcheck.e2e.KindEnvironment.PROXY_BOOTSTRAP;
import static io.github.tm.claimcheck.e2e.KindEnvironment.STORAGE_ID;
import static io.github.tm.claimcheck.e2e.KindEnvironment.THRESHOLD_BYTES;
import static io.github.tm.claimcheck.e2e.KindEnvironment.objectKey;
import static io.github.tm.claimcheck.e2e.KindEnvironment.sha256;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Produces and fetches through the proxy that runs in the kind cluster, with real Kafka clients, a real
 * broker, and LocalStack behind the S3 and STS calls, and then reads the same records straight from the
 * broker and the bucket to show what the proxy actually stored.
 */
@KindE2e
class ClaimCheckKindE2eTest {

    private static final Duration READ_TIMEOUT = Duration.ofSeconds(60);
    private static final byte[] KRC1 = "KRC1".getBytes(StandardCharsets.US_ASCII);

    private static KindEnvironment cluster;

    @BeforeAll
    static void connectToTheCluster() throws Exception {
        cluster = KindEnvironment.shared();
    }

    @Test
    void aLargeValueIsRestoredThroughTheProxyWhileTheBrokerHoldsOnlyAnEnvelope() throws Exception {
        String topic = E2eKafka.newTopic("large");
        byte[] value = E2eKafka.payload(5 * MIB);

        E2eKafka.send(topic, "order-1".getBytes(StandardCharsets.UTF_8), value);

        ConsumerRecord<byte[], byte[]> throughTheProxy = only(E2eKafka.read(PROXY_BOOTSTRAP, topic, 1, READ_TIMEOUT));
        assertArrayEquals(value, throughTheProxy.value(), "the proxy must restore the original value");

        ConsumerRecord<byte[], byte[]> onTheBroker = only(E2eKafka.read(BROKER_BOOTSTRAP, topic, 1, READ_TIMEOUT));
        ClaimCheckEnvelope envelope = new EnvelopeCodec().decode(onTheBroker.value()).orElseThrow();
        assertEquals(value.length, envelope.originalSize());
        assertArrayEquals(sha256(value), envelope.sha256());
        assertEquals(STORAGE_ID, envelope.storageId());
        assertTrue(onTheBroker.value().length < 100, "the broker must hold the envelope, not the payload");
        assertEquals(OptionalLong.of(value.length), cluster.objectSize(objectKey(topic, value)));
        cluster.assertProxyLogsDoNotExpose(value);
    }

    @Test
    void valuesAtOrBelowTheThresholdAndNullsStayInTheRecord() throws Exception {
        String topic = E2eKafka.newTopic("boundaries");
        byte[] atTheThreshold = E2eKafka.payload(THRESHOLD_BYTES);
        byte[] aboveTheThreshold = E2eKafka.payload(THRESHOLD_BYTES + 1);

        try (KafkaProducer<byte[], byte[]> producer = E2eKafka.producer(PROXY_BOOTSTRAP, Map.of())) {
            List<Future<RecordMetadata>> sends = List.of(
                    producer.send(new ProducerRecord<>(topic, bytes("at-threshold"), atTheThreshold)),
                    producer.send(new ProducerRecord<>(topic, bytes("empty"), new byte[0])),
                    producer.send(new ProducerRecord<>(topic, bytes("tombstone"), null)),
                    producer.send(new ProducerRecord<>(topic, bytes("above-threshold"), aboveTheThreshold)));
            for (Future<RecordMetadata> send : sends) {
                send.get(60, TimeUnit.SECONDS);
            }
        }

        List<ConsumerRecord<byte[], byte[]>> throughTheProxy = E2eKafka.read(PROXY_BOOTSTRAP, topic, 4, READ_TIMEOUT);
        assertEquals(4, throughTheProxy.size());
        assertArrayEquals(atTheThreshold, throughTheProxy.get(0).value());
        assertArrayEquals(new byte[0], throughTheProxy.get(1).value());
        assertNull(throughTheProxy.get(2).value(), "a tombstone must stay a tombstone");
        assertArrayEquals(aboveTheThreshold, throughTheProxy.get(3).value());

        List<ConsumerRecord<byte[], byte[]>> onTheBroker = E2eKafka.read(BROKER_BOOTSTRAP, topic, 4, READ_TIMEOUT);
        assertArrayEquals(atTheThreshold, onTheBroker.get(0).value(), "a value of exactly the threshold stays in the record");
        assertArrayEquals(new byte[0], onTheBroker.get(1).value());
        assertNull(onTheBroker.get(2).value());
        assertTrue(startsWithEnvelopeMagic(onTheBroker.get(3).value()), "a value one byte over the threshold must be offloaded");
        assertEquals(List.of(objectKey(topic, aboveTheThreshold)), cluster.objectKeysFor(topic));
    }

    @Test
    void keyHeadersAndTimestampSurviveTheRoundTrip() throws Exception {
        String topic = E2eKafka.newTopic("metadata");
        byte[] value = E2eKafka.payload(8 * 1024);
        long timestamp = System.currentTimeMillis() - Duration.ofDays(1).toMillis();
        List<Header> headers = List.of(
                new RecordHeader("trace-id", bytes("abc-123")),
                new RecordHeader("content-type", bytes("application/octet-stream")));

        try (KafkaProducer<byte[], byte[]> producer = E2eKafka.producer(PROXY_BOOTSTRAP, Map.of())) {
            producer.send(new ProducerRecord<>(topic, 0, timestamp, bytes("order-7"), value, headers)).get(60, TimeUnit.SECONDS);
        }

        for (String bootstrap : List.of(PROXY_BOOTSTRAP, BROKER_BOOTSTRAP)) {
            ConsumerRecord<byte[], byte[]> record = only(E2eKafka.read(bootstrap, topic, 1, READ_TIMEOUT));
            assertArrayEquals(bytes("order-7"), record.key());
            assertEquals(timestamp, record.timestamp());
            assertEquals(2, record.headers().toArray().length);
            assertArrayEquals(bytes("abc-123"), record.headers().lastHeader("trace-id").value());
            assertArrayEquals(bytes("application/octet-stream"), record.headers().lastHeader("content-type").value());
        }
    }

    @Test
    void identicalValuesOnOneTopicShareOneObject() throws Exception {
        String topic = E2eKafka.newTopic("identical");
        byte[] value = E2eKafka.payload(4000);

        E2eKafka.send(topic, bytes("first"), value);
        E2eKafka.send(topic, bytes("second"), value);

        assertEquals(List.of(objectKey(topic, value)), cluster.objectKeysFor(topic));
        List<ConsumerRecord<byte[], byte[]>> onTheBroker = E2eKafka.read(BROKER_BOOTSTRAP, topic, 2, READ_TIMEOUT);
        assertArrayEquals(onTheBroker.get(0).value(), onTheBroker.get(1).value(), "identical values must produce identical envelopes");
    }

    @Test
    void manyRecordsOfMixedSizesAreRestoredIntactAndInOrder() throws Exception {
        String topic = E2eKafka.newTopic("mixed");
        int count = 100;
        List<byte[]> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add(E2eKafka.payload(200 + (i * 3_001) % 300_000));
        }

        try (KafkaProducer<byte[], byte[]> producer = E2eKafka.producer(PROXY_BOOTSTRAP, Map.of())) {
            List<Future<RecordMetadata>> sends = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                sends.add(producer.send(new ProducerRecord<>(topic, bytes(Integer.toString(i)), values.get(i))));
            }
            for (Future<RecordMetadata> send : sends) {
                send.get(120, TimeUnit.SECONDS);
            }
        }

        List<ConsumerRecord<byte[], byte[]>> records = E2eKafka.read(PROXY_BOOTSTRAP, topic, count, Duration.ofSeconds(120));
        assertEquals(count, records.size());
        for (int i = 0; i < count; i++) {
            ConsumerRecord<byte[], byte[]> record = records.get(i);
            assertEquals(Integer.toString(i), new String(record.key(), StandardCharsets.UTF_8), "records must stay in order");
            assertArrayEquals(values.get(i), record.value(), "record " + i + " was not restored intact");
        }
        List<String> expectedKeys = values.stream()
                .filter(value -> value.length > THRESHOLD_BYTES)
                .map(value -> objectKey(topic, value))
                .distinct()
                .sorted()
                .toList();
        assertEquals(expectedKeys, cluster.objectKeysFor(topic).stream().sorted().toList());
    }

    private static boolean startsWithEnvelopeMagic(byte[] value) {
        return value != null && value.length >= KRC1.length && Arrays.equals(Arrays.copyOf(value, KRC1.length), KRC1);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static <T> T only(List<T> records) {
        assertEquals(1, records.size());
        return records.get(0);
    }
}
