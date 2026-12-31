/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreException;
import io.github.tm.claimcheck.spi.ObjectStoreException.Reason;
import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Round-trips objects through a disposable LocalStack container exercising the real AWS SDK path:
 * {@code sts:AssumeRole} for the mapping's role, then S3 {@code PutObject} and {@code GetObject}
 * with the expected bucket owner (ADR 0007, ADR 0009).
 *
 * <p>Prerequisite: a working Docker daemon. The test is skipped when none is reachable, so
 * {@code ./gradlew check} still passes without Docker. No AWS account, production credentials, or
 * network access to AWS is used: LocalStack accepts the static test credentials below, and the
 * container and its bucket are discarded when the test class finishes.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class S3StoreIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final DockerImageName LOCALSTACK_IMAGE = DockerImageName.parse("localstack/localstack:4.9");
    private static final int EDGE_PORT = 4566;
    private static final String REGION = "us-east-1";
    private static final String BUCKET = "example-claim-checks-orders";

    /** LocalStack's own account id, so the expected bucket owner check passes against it. */
    private static final String ACCOUNT_ID = "000000000000";

    private static final String TOPIC = TestTargets.ORDERS_TOPIC;
    private static final String STORAGE_ID = TestTargets.ORDERS_STORAGE_ID;
    private static final String ROLE_PATH = TestTargets.ORDERS_ROLE_PATH;
    private static final String EXTERNAL_ID = TestTargets.ORDERS_EXTERNAL_ID;

    private static final int KIB = 1024;

    /** Above every payload these tests store; the size limit has its own test. */
    private static final long MAX_BYTES = 8L * KIB * KIB;

    private static final int CLAIM_CHECK_DIGEST_LENGTH = 64;
    private static final int BYTE_PATTERN_PERIOD = 251;

    private static final String OBJECT_KEY = objectKey('a');

    private static final StaticCredentialsProvider PROXY_IDENTITY =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));

    private GenericContainer<?> localstack;
    private URI endpoint;
    private ObjectStore store;

    @BeforeAll
    void startLocalStack() {
        assumeTrue(DockerClientFactory.instance().isDockerAvailable(),
                "Docker is required for the S3 object store integration test");

        localstack = new GenericContainer<>(LOCALSTACK_IMAGE)
                .withExposedPorts(EDGE_PORT)
                .withEnv("SERVICES", "s3,sts")
                .withEnv("DEBUG", "0")
                .waitingFor(Wait.forLogMessage(".*Ready\\.\n", 1).withStartupTimeout(Duration.ofMinutes(3)));
        localstack.start();

        endpoint = URI.create("http://" + localstack.getHost() + ":" + localstack.getMappedPort(EDGE_PORT));
        createBucket();
    }

    @AfterAll
    void stopLocalStack() {
        if (localstack != null) {
            localstack.stop();
        }
    }

    @BeforeEach
    void createStore() {
        store = new S3Store(new S3Clients(
                new S3ObjectStoreConfig(endpoint.toString(), true, true),
                PROXY_IDENTITY));
    }

    @AfterEach
    void closeStore() {
        if (store != null) {
            store.close();
        }
    }

    @Test
    void roundTripsARecordValueThroughS3() {
        var value = "a large record value that the filter offloads".getBytes(StandardCharsets.UTF_8);

        join(store.put(target(), OBJECT_KEY, value, TIMEOUT));

        assertArrayEquals(value, join(store.get(target(), OBJECT_KEY, MAX_BYTES, TIMEOUT)));
    }

    @Test
    void roundTripsAValueLargerThanTheDefaultThreshold() {
        var value = new byte[2 * KIB * KIB];
        for (int i = 0; i < value.length; i++) {
            value[i] = (byte) (i % BYTE_PATTERN_PERIOD);
        }
        var key = objectKey('b');

        join(store.put(target(), key, value, TIMEOUT));

        assertArrayEquals(value, join(store.get(target(), key, MAX_BYTES, TIMEOUT)));
    }

    @Test
    void repeatedUploadOfTheSameBytesOverwritesTheSameObject() {
        var value = "retried produce".getBytes(StandardCharsets.UTF_8);
        var key = objectKey('c');

        join(store.put(target(), key, value, TIMEOUT));
        join(store.put(target(), key, value, TIMEOUT));

        assertArrayEquals(value, join(store.get(target(), key, MAX_BYTES, TIMEOUT)));
        assertEquals(1, countObjects(key));
    }

    @Test
    void emptyValueRoundTrips() {
        var key = objectKey('d');

        join(store.put(target(), key, new byte[0], TIMEOUT));

        assertArrayEquals(new byte[0], join(store.get(target(), key, MAX_BYTES, TIMEOUT)));
    }

    @Test
    void missingObjectIsReportedAsNotFound() {
        var key = objectKey('e');

        assertEquals(Reason.NOT_FOUND, reasonOf(store.get(target(), key, MAX_BYTES, TIMEOUT)));
    }

    @Test
    void missingBucketIsNotReportedAsAMissingObject() {
        var missingBucket = new StorageTarget(
                STORAGE_ID,
                "example-claim-checks-absent",
                REGION,
                roleArn(),
                ACCOUNT_ID,
                null,
                TOPIC);

        var reason = reasonOf(store.get(missingBucket, OBJECT_KEY, MAX_BYTES, TIMEOUT));

        assertEquals(Reason.OTHER, reason, "a missing bucket must stay retriable, not surface as a corrupt record");
    }

    @Test
    void anObjectLargerThanTheRecordClaimsIsRejectedRatherThanBuffered() {
        var key = objectKey('f');
        var smallLimit = KIB;
        var value = new byte[256 * smallLimit];

        join(store.put(target(), key, value, TIMEOUT));

        assertEquals(Reason.OTHER, reasonOf(store.get(target(), key, smallLimit, TIMEOUT)),
                "the store must refuse an object larger than the envelope claims");
    }

    @Test
    void closedStoreRefusesFurtherOperations() {
        store.close();

        assertEquals(Reason.OTHER, reasonOf(store.get(target(), OBJECT_KEY, MAX_BYTES, TIMEOUT)));
    }

    private void createBucket() {
        try (var admin = adminClient()) {
            admin.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
        }
    }

    private long countObjects(String key) {
        try (var admin = adminClient()) {
            return admin.listObjectsV2(request -> request.bucket(BUCKET).prefix(key))
                    .contents()
                    .size();
        }
    }

    private S3Client adminClient() {
        return S3Client.builder()
                .region(Region.of(REGION))
                .endpointOverride(endpoint)
                .credentialsProvider(PROXY_IDENTITY)
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build();
    }

    private static StorageTarget target() {
        return new StorageTarget(STORAGE_ID, BUCKET, REGION, roleArn(), ACCOUNT_ID, EXTERNAL_ID, TOPIC);
    }

    private static String roleArn() {
        return "arn:aws:iam::" + ACCOUNT_ID + ":" + ROLE_PATH;
    }

    private static String objectKey(char digestCharacter) {
        return "claim-checks/" + TOPIC + "/" + String.valueOf(digestCharacter).repeat(CLAIM_CHECK_DIGEST_LENGTH);
    }

    private static <T> T join(CompletionStage<T> stage) {
        return stage.toCompletableFuture().join();
    }

    private static Reason reasonOf(CompletionStage<?> stage) {
        var error = assertThrows(CompletionException.class, () -> join(stage));
        return assertInstanceOf(ObjectStoreException.class, error.getCause()).reason();
    }
}
