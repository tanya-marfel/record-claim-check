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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Real Kafka clients for the end-to-end scenarios. Producers and consumers use the proxy's bootstrap
 * address as an application would, and the broker's address stands for a client that bypasses the proxy.
 */
final class E2eKafka {

    static final String PAYLOAD_MARKER = "claim-check-e2e-payload-marker:";
    static final int MIB = 1024 * 1024;

    private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(500);

    private E2eKafka() {
    }

    static String newTopic(String purpose) throws Exception {
        String topic = "orders.e2e." + purpose + "." + UUID.randomUUID().toString().substring(0, 8);
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KindEnvironment.BROKER_BOOTSTRAP))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(ADMIN_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }
        return topic;
    }

    static byte[] payload(int size) {
        byte[] marker = PAYLOAD_MARKER.getBytes(StandardCharsets.US_ASCII);
        byte[] value = new byte[size];
        new Random(size).nextBytes(value);
        System.arraycopy(marker, 0, value, 0, Math.min(marker.length, size));
        return value;
    }

    static byte[] filled(int size, char character) {
        byte[] value = new byte[size];
        Arrays.fill(value, (byte) character);
        return value;
    }

    static KafkaProducer<byte[], byte[]> producer(String bootstrap, Map<String, Object> overrides) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 16 * MIB);
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 64L * MIB);
        config.putAll(overrides);
        return new KafkaProducer<>(config);
    }

    static void send(String topic, byte[] key, byte[] value) throws Exception {
        try (KafkaProducer<byte[], byte[]> producer = producer(KindEnvironment.PROXY_BOOTSTRAP, Map.of())) {
            producer.send(new ProducerRecord<>(topic, key, value)).get(60, TimeUnit.SECONDS);
        }
    }

    static KafkaConsumer<byte[], byte[]> consumer(String bootstrap, String topic) {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 32 * MIB);
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config);
        TopicPartition partition = new TopicPartition(topic, 0);
        consumer.assign(List.of(partition));
        consumer.seekToBeginning(List.of(partition));
        return consumer;
    }

    static List<ConsumerRecord<byte[], byte[]>> read(String bootstrap, String topic, int expected, Duration timeout) {
        try (KafkaConsumer<byte[], byte[]> consumer = consumer(bootstrap, topic)) {
            return pollUntil(consumer, expected, timeout);
        }
    }

    static List<ConsumerRecord<byte[], byte[]>> readEverythingWithin(String bootstrap, String topic, Duration window) {
        try (KafkaConsumer<byte[], byte[]> consumer = consumer(bootstrap, topic)) {
            return pollFor(consumer, window);
        }
    }

    static List<ConsumerRecord<byte[], byte[]>> pollUntil(KafkaConsumer<byte[], byte[]> consumer, int expected, Duration timeout) {
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (records.size() < expected && System.nanoTime() < deadline) {
            consumer.poll(POLL_INTERVAL).forEach(records::add);
        }
        return records;
    }

    static List<ConsumerRecord<byte[], byte[]>> pollFor(KafkaConsumer<byte[], byte[]> consumer, Duration window) {
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        long deadline = System.nanoTime() + window.toNanos();
        while (System.nanoTime() < deadline) {
            consumer.poll(POLL_INTERVAL).forEach(records::add);
        }
        return records;
    }
}
