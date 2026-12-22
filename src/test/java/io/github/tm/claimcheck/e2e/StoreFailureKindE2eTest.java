/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import io.github.tm.claimcheck.envelope.ClaimCheckEnvelope;
import io.github.tm.claimcheck.envelope.EnvelopeCodec;

import static io.github.tm.claimcheck.e2e.KindEnvironment.BROKER_BOOTSTRAP;
import static io.github.tm.claimcheck.e2e.KindEnvironment.PROXY_BOOTSTRAP;
import static io.github.tm.claimcheck.e2e.KindEnvironment.objectKey;
import static io.github.tm.claimcheck.e2e.KindEnvironment.sha256;
import static io.github.tm.claimcheck.e2e.KindEnvironment.sha256Hex;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What producers and consumers see when the store fails or a reference cannot be trusted, in the real
 * proxy, so that a failed upload leaves nothing on the broker and a failed restore never returns an
 * envelope or a wrong payload (ADR 0004).
 *
 * <p>LocalStack keeps nothing across a restart, so a scenario that stops it puts back the objects it
 * needs once the store returns.
 */
@KindE2e
class StoreFailureKindE2eTest {

    private static final Duration READ_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration QUIET_WINDOW = Duration.ofSeconds(20);

    private static KindEnvironment cluster;

    @BeforeAll
    static void connectToTheCluster() throws Exception {
        cluster = KindEnvironment.shared();
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(ObjectDamage.class)
    void aDamagedObjectFailsTheConsumerInsteadOfReturningTheValue(ObjectDamage damage) throws Exception {
        String topic = E2eKafka.newTopic(damage.topicPurpose);
        byte[] value = E2eKafka.payload(3000);
        E2eKafka.send(topic, "k".getBytes(UTF_8), value);
        damage.applyTo(cluster, objectKey(topic, value), value);

        try (KafkaConsumer<byte[], byte[]> consumer = E2eKafka.consumer(PROXY_BOOTSTRAP, topic)) {
            KafkaException failure = assertThrows(KafkaException.class, () -> E2eKafka.pollUntil(consumer, 1, READ_TIMEOUT),
                    damage.reasonItMustNotBeReturned);
            assertReportsACorruptRecordWithoutNamingTheObject(failure, topic, value);
        }
        cluster.assertProxyLogsDoNotExpose(value);
    }

    @Test
    void aMalformedEnvelopeWrittenStraightToTheBrokerFailsTheConsumer() throws Exception {
        String topic = E2eKafka.newTopic("malformed");
        byte[] truncatedEnvelope = ByteBuffer.allocate(8).put("KRC1".getBytes(StandardCharsets.US_ASCII)).put((byte) 1).put((byte) 0).put((byte) 0).put((byte) 0).array();
        try (KafkaProducer<byte[], byte[]> producer = E2eKafka.producer(BROKER_BOOTSTRAP, Map.of())) {
            producer.send(new ProducerRecord<>(topic, "k".getBytes(UTF_8), truncatedEnvelope)).get(60, TimeUnit.SECONDS);
        }

        try (KafkaConsumer<byte[], byte[]> consumer = E2eKafka.consumer(PROXY_BOOTSTRAP, topic)) {
            KafkaException failure = assertThrows(KafkaException.class, () -> E2eKafka.pollUntil(consumer, 1, READ_TIMEOUT),
                    "a malformed envelope must not be returned as a value");
            assertReportsACorruptRecordWithoutNamingTheObject(failure, topic, truncatedEnvelope);
        }
    }

    @Test
    void anEnvelopeNamingAnUnknownStorageIdIsNeverResolvedAndNeverReturned() throws Exception {
        String topic = E2eKafka.newTopic("unknown-storage");
        byte[] value = E2eKafka.payload(3000);
        byte[] envelope = new EnvelopeCodec().encode(new ClaimCheckEnvelope(value.length, sha256(value), "not-a-configured-mapping"));
        try (KafkaProducer<byte[], byte[]> producer = E2eKafka.producer(BROKER_BOOTSTRAP, Map.of())) {
            producer.send(new ProducerRecord<>(topic, "k".getBytes(UTF_8), envelope)).get(60, TimeUnit.SECONDS);
        }

        try (KafkaConsumer<byte[], byte[]> consumer = E2eKafka.consumer(PROXY_BOOTSTRAP, topic)) {
            List<ConsumerRecord<byte[], byte[]>> records = E2eKafka.pollFor(consumer, QUIET_WINDOW);
            assertTrue(records.isEmpty(), "a reference to storage that no mapping names must not be returned or followed");
        }
    }

    @Test
    void aProduceFailsAndNothingReachesTheBrokerWhileTheStoreIsUnavailable() throws Exception {
        String topic = E2eKafka.newTopic("store-down-produce");
        byte[] value = E2eKafka.payload(4000);

        try {
            cluster.scaleLocalstack(0);
            try (KafkaProducer<byte[], byte[]> producer = E2eKafka.producer(PROXY_BOOTSTRAP, Map.of(
                    ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000,
                    ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000,
                    ProducerConfig.MAX_BLOCK_MS_CONFIG, 15_000))) {
                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> producer.send(new ProducerRecord<>(topic, "k".getBytes(UTF_8), value)).get(60, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, failure.getCause(), "the producer retries a retriable error until its delivery timeout");
            }
            assertTrue(E2eKafka.readEverythingWithin(BROKER_BOOTSTRAP, topic, Duration.ofSeconds(5)).isEmpty(),
                    "neither the payload nor an envelope may reach the broker after a failed upload");
        }
        finally {
            cluster.scaleLocalstack(1);
        }

        E2eKafka.send(topic, "k".getBytes(UTF_8), value);
        assertArrayEquals(value, E2eKafka.read(PROXY_BOOTSTRAP, topic, 1, READ_TIMEOUT).get(0).value());
        assertEquals(1, E2eKafka.read(BROKER_BOOTSTRAP, topic, 1, READ_TIMEOUT).size());
        cluster.assertProxyLogsDoNotExpose(value);
    }

    @Test
    void aConsumerKeepsRetryingWithoutAnErrorWhileTheStoreIsUnavailableAndThenRestoresTheValue() throws Exception {
        String topic = E2eKafka.newTopic("store-down-fetch");
        byte[] value = E2eKafka.payload(6000);
        E2eKafka.send(topic, "k".getBytes(UTF_8), value);
        String key = objectKey(topic, value);

        try (KafkaConsumer<byte[], byte[]> consumer = E2eKafka.consumer(PROXY_BOOTSTRAP, topic)) {
            try {
                cluster.scaleLocalstack(0);
                List<ConsumerRecord<byte[], byte[]>> whileDown = E2eKafka.pollFor(consumer, QUIET_WINDOW);
                assertTrue(whileDown.isEmpty(), "no value, and no envelope, may be returned while the store is unavailable");
                assertEquals(1, E2eKafka.read(BROKER_BOOTSTRAP, topic, 1, READ_TIMEOUT).size(), "the envelope stays on the broker");
            }
            finally {
                cluster.scaleLocalstack(1);
            }
            cluster.putObject(key, value);

            List<ConsumerRecord<byte[], byte[]>> afterwards = E2eKafka.pollUntil(consumer, 1, Duration.ofSeconds(90));
            assertEquals(1, afterwards.size(), "the same consumer must receive the record once the store has the object again");
            assertArrayEquals(value, afterwards.get(0).value());
        }
        cluster.assertProxyLogsDoNotExpose(value);
    }

    private static void assertReportsACorruptRecordWithoutNamingTheObject(KafkaException failure, String topic, byte[] value) {
        String message = String.valueOf(failure.getMessage());
        assertTrue(message.contains("corrupt message"), "the fetch must fail with CORRUPT_MESSAGE, not another error: " + message);
        assertFalse(message.contains(sha256Hex(value)), "the error must not carry the digest or object key");
        assertFalse(message.contains(KindEnvironment.KEY_PREFIX), "the error must not carry the object key");
        assertFalse(message.contains(KindEnvironment.BUCKET), "the error must not name the bucket");
        assertFalse(message.contains(topic + "/"), "the error must not carry the object key");
    }

    private enum ObjectDamage {
        MISSING("a missing object", "missing-object", "a record whose object is missing must not be returned") {
            @Override
            void applyTo(KindEnvironment cluster, String key, byte[] value) throws Exception {
                cluster.deleteObject(key);
            }
        },
        DIFFERENT_CONTENT_OF_THE_SAME_SIZE("an object with different content of the same size", "wrong-content",
                "an object that fails the digest check must not be returned") {
            @Override
            void applyTo(KindEnvironment cluster, String key, byte[] value) throws Exception {
                cluster.putObject(key, E2eKafka.filled(value.length, 'x'));
            }
        },
        TRUNCATED("a truncated object", "truncated", "an object smaller than its envelope declares must not be returned") {
            @Override
            void applyTo(KindEnvironment cluster, String key, byte[] value) throws Exception {
                cluster.putObject(key, Arrays.copyOf(value, value.length - 1));
            }
        };

        private final String description;
        private final String topicPurpose;
        private final String reasonItMustNotBeReturned;

        ObjectDamage(String description, String topicPurpose, String reasonItMustNotBeReturned) {
            this.description = description;
            this.topicPurpose = topicPurpose;
            this.reasonItMustNotBeReturned = reasonItMustNotBeReturned;
        }

        abstract void applyTo(KindEnvironment cluster, String key, byte[] value) throws Exception;

        @Override
        public String toString() {
            return description;
        }
    }
}
