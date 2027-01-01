/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** The Kafka clients of the load test: topics on the broker, traffic through the proxy. */
final class KafkaLoad {

    static final String CHECKSUM_HEADER = "crc32c";
    private static final int RECORD_OVERHEAD_BYTES = 256;
    private static final int REQUEST_HEADROOM_BYTES = 1_048_576;
    private static final long SMALLEST_BUFFER_BYTES = 64L * 1_048_576;

    private final Settings settings;

    KafkaLoad(Settings settings) {
        this.settings = settings;
    }

    String topic(String scenario) {
        return "loadtest." + settings.runId() + "." + scenario;
    }

    void createTopic(String topic, int partitions) {
        var properties = Map.<String, Object>of("bootstrap.servers", settings.brokerBootstrap());
        try (var admin = Admin.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw new IllegalStateException("could not create topic " + topic, e.getCause());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    /** A producer that sends what one {@link #sendBatch} hands it as one batch in one request. */
    KafkaProducer<byte[], byte[]> producer(BatchShape shape) {
        return producer(shape, 60_000);
    }

    KafkaProducer<byte[], byte[]> producer(BatchShape shape, int lingerMillis) {
        int batchBytes = Math.toIntExact(shape.records() * (long) (shape.valueBytes() + RECORD_OVERHEAD_BYTES));
        var properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.proxyBootstrap());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.LINGER_MS_CONFIG, lingerMillis);
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        properties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        properties.put(ProducerConfig.BATCH_SIZE_CONFIG, batchBytes);
        properties.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, Math.addExact(batchBytes, REQUEST_HEADROOM_BYTES));
        properties.put(ProducerConfig.BUFFER_MEMORY_CONFIG, Math.max(SMALLEST_BUFFER_BYTES, 3L * batchBytes));
        return new KafkaProducer<>(properties, new ByteArraySerializer(), new ByteArraySerializer());
    }

    /** Sends the values to one partition and returns how long the broker took to acknowledge all of them. */
    static long sendBatch(KafkaProducer<byte[], byte[]> producer, String topic, int partition, List<byte[]> values,
                          Header... headers) {
        var records = values.stream()
                .map(value -> record(topic, partition, value, headers))
                .toList();
        long started = System.nanoTime();
        var sends = new ArrayList<Future<RecordMetadata>>(records.size());
        records.forEach(record -> sends.add(producer.send(record)));
        producer.flush();
        long acknowledged = System.nanoTime() - started;
        sends.forEach(KafkaLoad::requireSuccess);
        return acknowledged;
    }

    static List<byte[]> values(Payloads payloads, int records) {
        return IntStream.range(0, records).mapToObj(ignored -> payloads.next()).toList();
    }

    KafkaConsumer<byte[], byte[]> consumer(Map<String, Object> overrides) {
        var properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, settings.proxyBootstrap());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.putAll(overrides);
        return new KafkaConsumer<>(properties, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    static List<TopicPartition> partitions(String topic, int count) {
        return IntStream.range(0, count).mapToObj(partition -> new TopicPartition(topic, partition)).toList();
    }

    static boolean isRestoredUnchanged(ConsumerRecord<byte[], byte[]> record) {
        var expected = record.headers().lastHeader(CHECKSUM_HEADER);
        return expected != null && record.value() != null
                && Arrays.equals(expected.value(), Payloads.checksum(record.value()));
    }

    static ProducerRecord<byte[], byte[]> record(String topic, int partition, byte[] value, Header[] headers) {
        var record = new ProducerRecord<byte[], byte[]>(topic, partition, null, value);
        record.headers().add(CHECKSUM_HEADER, Payloads.checksum(value));
        Arrays.stream(headers).forEach(record.headers()::add);
        return record;
    }

    private static void requireSuccess(Future<RecordMetadata> send) {
        try {
            send.get();
        } catch (ExecutionException e) {
            throw new BatchFailedException(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    static final class BatchFailedException extends RuntimeException {
        BatchFailedException(Throwable cause) {
            super(cause.getClass().getSimpleName(), cause);
        }
    }
}
