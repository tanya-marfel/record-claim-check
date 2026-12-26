/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * A Kafka broker and LocalStack on a Docker network with no route out of it, so that nothing the
 * proxy image does there can reach AWS. The Kafka clients therefore run inside the broker's
 * container.
 */
final class ProxyImageEnvironment implements AutoCloseable {

    static final String LOCALSTACK_ENDPOINT_HOST = "localstack:4566";
    static final String BUCKET = "example-claim-checks-orders";
    static final int THRESHOLD_BYTES = 1024;

    private static final String PROXY_HOST = "claim-check-proxy";
    private static final String PROXY_BOOTSTRAP = PROXY_HOST + ":9192";
    private static final String BROKER_BOOTSTRAP = "kafka:9092";
    private static final String KAFKA_BIN = "/opt/kafka/bin/";

    private static final String SHARED_AWS_CONFIG = "/etc/claim-check/aws/config";
    private static final String PROXY_CONFIG = "/etc/claim-check/proxy-config.yaml";
    private static final String MAPPINGS = "/etc/claim-check/mappings.yaml";
    private static final String WEB_IDENTITY_TOKEN = "/etc/claim-check/web-identity-token";
    private static final int READABLE_BY_THE_PROXY_USER = 0444;

    private static final Duration STARTUP_TIMEOUT = Duration.ofMinutes(3);
    private static final Duration LOG_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration LOG_POLL_INTERVAL = Duration.ofMillis(250);

    private final Network network = Network.builder()
            .createNetworkCmdModifier(command -> command.withInternal(true))
            .build();

    private final GenericContainer<?> localstack = new GenericContainer<>(DockerImageName.parse("localstack/localstack:4.9"))
            .withNetwork(network)
            .withNetworkAliases("localstack")
            .withEnv("SERVICES", "s3,sts")
            .withEnv("DISABLE_EVENTS", "1")
            .waitingFor(Wait.forLogMessage(".*Ready\\.\n", 1).withStartupTimeout(STARTUP_TIMEOUT));

    private final GenericContainer<?> kafka = new GenericContainer<>(DockerImageName.parse("apache/kafka:4.3.1"))
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withEnv(Map.ofEntries(
                    Map.entry("KAFKA_NODE_ID", "1"),
                    Map.entry("KAFKA_PROCESS_ROLES", "broker,controller"),
                    Map.entry("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093"),
                    Map.entry("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://" + BROKER_BOOTSTRAP),
                    Map.entry("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
                    Map.entry("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"),
                    Map.entry("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093"),
                    Map.entry("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
                    Map.entry("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
                    Map.entry("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")))
            .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1).withStartupTimeout(STARTUP_TIMEOUT));

    private final String proxyImage;

    ProxyImageEnvironment() {
        proxyImage = buildProxyImage();
        localstack.start();
        kafka.start();
        run(localstack, "awslocal", "s3", "mb", "s3://" + BUCKET);
    }

    /**
     * Starts the image with a web identity token as its only source of an identity, so that the
     * default credential chain has to call STS through an SDK client to obtain one.
     */
    Proxy startProxy(String objectStoreConfig, String sharedAwsConfig) {
        var container = new GenericContainer<>(DockerImageName.parse(proxyImage))
                .withNetwork(network)
                .withNetworkAliases(PROXY_HOST)
                .withEnv("AWS_WEB_IDENTITY_TOKEN_FILE", WEB_IDENTITY_TOKEN)
                .withEnv("AWS_ROLE_ARN", "arn:aws:iam::000000000000:role/claim-check-proxy")
                .withEnv("AWS_REGION", "us-east-1")
                .withEnv("AWS_CONFIG_FILE", SHARED_AWS_CONFIG)
                .withEnv("AWS_SHARED_CREDENTIALS_FILE", "/etc/claim-check/aws/no-credentials")
                .withEnv("AWS_EC2_METADATA_DISABLED", "true")
                .withCopyToContainer(file("not-a-real-token"), WEB_IDENTITY_TOKEN)
                .withCopyToContainer(file(sharedAwsConfig), SHARED_AWS_CONFIG)
                .withCopyToContainer(file(proxyConfig(objectStoreConfig)), PROXY_CONFIG)
                .withCopyToContainer(file(mappings()), MAPPINGS)
                .withCommand("--config", PROXY_CONFIG)
                .waitingFor(Wait.forLogMessage(".*Kroxylicious is started.*\n", 1).withStartupTimeout(STARTUP_TIMEOUT));
        container.start();
        return new Proxy(container);
    }

    void createTopic(String topic) {
        run(kafka, KAFKA_BIN + "kafka-topics.sh", "--bootstrap-server", BROKER_BOOTSTRAP,
                "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1");
    }

    /** Sends each value through the proxy, and returns how the producer ended. */
    ExecResult produceThroughTheProxy(String topic, List<String> values) {
        var input = "/tmp/" + topic + ".values";
        kafka.copyFileToContainer(Transferable.of(String.join("\n", values) + "\n"), input);
        return exec(kafka, "sh", "-c", KAFKA_BIN + "kafka-console-producer.sh --sync"
                + " --bootstrap-server " + PROXY_BOOTSTRAP
                + " --topic " + topic
                + " --command-property request.timeout.ms=20000"
                + " --command-property delivery.timeout.ms=30000"
                + " <" + input);
    }

    String consumeThroughTheProxy(String topic, int count) {
        return consume(PROXY_BOOTSTRAP, topic, count);
    }

    String consumeFromTheBroker(String topic, int count) {
        return consume(BROKER_BOOTSTRAP, topic, count);
    }

    long recordCountOnTheBroker(String topic) {
        var offsets = run(kafka, KAFKA_BIN + "kafka-get-offsets.sh", "--bootstrap-server", BROKER_BOOTSTRAP,
                "--topic", topic).strip();
        return Long.parseLong(offsets.substring(offsets.lastIndexOf(':') + 1));
    }

    /**
     * Returns how many role assumptions LocalStack has logged. It first sends an STS request of its
     * own and waits to see it logged, so that a count taken after a produce includes every request
     * that the produce caused.
     */
    long roleAssumptionsReceivedByLocalStack() {
        var marker = "AWS sts.GetCallerIdentity";
        var before = occurrences(localstack.getLogs(), marker);
        run(localstack, "awslocal", "sts", "get-caller-identity");
        var log = await(localstack::getLogs, text -> occurrences(text, marker) > before);
        assertEquals(before + 1, occurrences(log, marker), "LocalStack must log each STS request it receives");
        return occurrences(log, "AWS sts.AssumeRole");
    }

    @Override
    public void close() {
        kafka.stop();
        localstack.stop();
        network.close();
    }

    /** Builds what {@code deploy/docker/build-image.sh} builds, from the same Dockerfile and plugin directory. */
    private static String buildProxyImage() {
        return new ImageFromDockerfile("claim-check-proxy:e2e", false)
                .withFileFromPath("Dockerfile", requiredPath("claimcheck.deployDirectory").resolve("docker/Dockerfile"))
                .withFileFromPath("claim-check", requiredPath("claimcheck.pluginDirectory"))
                .get();
    }

    private static Path requiredPath(String property) {
        var value = System.getProperty(property);
        assertNotNull(value, property + " is set by the e2eImage task; run this test through Gradle");
        return Path.of(value);
    }

    private String consume(String bootstrap, String topic, int count) {
        return run(kafka, KAFKA_BIN + "kafka-console-consumer.sh", "--bootstrap-server", bootstrap,
                "--topic", topic, "--from-beginning", "--max-messages", Integer.toString(count),
                "--timeout-ms", "60000");
    }

    private static Transferable file(String content) {
        return Transferable.of(content, READABLE_BY_THE_PROXY_USER);
    }

    private static String proxyConfig(String objectStoreConfig) {
        return """
                clusterDefinitions:
                  - name: kafka
                    bootstrapServers: %s
                virtualClusters:
                  - name: claim-check
                    target:
                      cluster: kafka
                    gateways:
                      - name: plaintext
                        portIdentifiesNode:
                          bootstrapAddress: 0.0.0.0:9192
                          advertisedBrokerAddressPattern: %s
                    logNetwork: false
                    logFrames: false
                filterDefinitions:
                  - name: claim-check
                    type: ClaimCheck
                    config:
                      mappingSource: FileMappingSource
                      mappingSourceConfig:
                        path: %s
                      objectStore: S3ObjectStore
                      objectStoreConfig:
                %s
                      topicOwnership:
                        - namespace: team-orders
                          topics: ["orders.*"]
                defaultFilters:
                  - claim-check
                """.formatted(BROKER_BOOTSTRAP, PROXY_HOST, MAPPINGS, objectStoreConfig.indent(8).stripTrailing());
    }

    private static String mappings() {
        return """
                - apiVersion: claimcheck.example.com/v1alpha1
                  kind: StorageMapping
                  metadata:
                    name: orders-large-payloads
                    namespace: team-orders
                  spec:
                    topics: ["orders.*"]
                    bucketName: %s
                    region: us-east-1
                    roleArn: arn:aws:iam::000000000000:role/claim-check/orders
                    externalId: example-external-id-change-me
                    keyPrefix: claim-checks/
                    thresholdBytes: %d
                    state: active
                """.formatted(BUCKET, THRESHOLD_BYTES);
    }

    private static String run(GenericContainer<?> container, String... command) {
        var result = exec(container, command);
        assertEquals(0, result.getExitCode(),
                () -> String.join(" ", command) + " failed: " + result.getStderr());
        return result.getStdout();
    }

    private static ExecResult exec(GenericContainer<?> container, String... command) {
        try {
            return container.execInContainer(command);
        }
        catch (IOException e) {
            throw new IllegalStateException("Could not run a command in a container", e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while running a command in a container", e);
        }
    }

    /** Returns the first text that satisfies {@code enough}, or the last one read when none does in time. */
    private static String await(Supplier<String> text, Predicate<String> enough) {
        var deadline = System.nanoTime() + LOG_TIMEOUT.toNanos();
        var current = text.get();
        while (!enough.test(current) && System.nanoTime() < deadline) {
            try {
                Thread.sleep(LOG_POLL_INTERVAL.toMillis());
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for a log line", e);
            }
            current = text.get();
        }
        return current;
    }

    private static long occurrences(String text, String part) {
        return text.split(Pattern.quote(part), -1).length - 1L;
    }

    /** One running proxy. */
    static final class Proxy implements AutoCloseable {

        private final GenericContainer<?> container;

        private Proxy(GenericContainer<?> container) {
            this.container = container;
        }

        void replaceSharedAwsConfig(String content) {
            container.copyFileToContainer(file(content), SHARED_AWS_CONFIG);
        }

        String log() {
            return container.getLogs();
        }

        /** Returns the log, having waited a while for a line that holds every one of {@code parts}. */
        String logAwaiting(String... parts) {
            return await(container::getLogs, text -> text.lines()
                    .anyMatch(line -> List.of(parts).stream().allMatch(line::contains)));
        }

        @Override
        public void close() {
            container.stop();
        }
    }
}
