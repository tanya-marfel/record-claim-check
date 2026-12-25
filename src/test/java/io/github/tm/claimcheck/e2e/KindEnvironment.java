/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.awaitility.Awaitility;

import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * The kind cluster that {@code deploy/kind/up.sh} creates, reached only through its own kubeconfig and a
 * {@code kind-} context so that no other cluster can be touched. It forwards the proxy's and the
 * broker's ports to this machine, and the JVM resolves their service names to loopback through
 * {@code deploy/kind/e2e.hosts}, so real Kafka clients can use the addresses the proxy advertises.
 */
final class KindEnvironment {

    static final String NAMESPACE = "claim-check";
    static final String BUCKET = "example-claim-checks-orders";
    static final String KEY_PREFIX = "claim-checks/";
    static final String STORAGE_ID = "orders-large-payloads";
    static final int THRESHOLD_BYTES = 1024;
    static final String PROXY_BOOTSTRAP = "claim-check-proxy:9192";
    static final String BROKER_BOOTSTRAP = "kafka:9092";

    private static final String PROXY_LABEL = "app.kubernetes.io/name=claim-check-proxy";
    private static final String MAPPINGS_CONFIG_MAP = "claim-check-mappings";
    private static final String MAPPINGS_KEY = "mappings.yaml";
    private static final Duration COMMAND_TIMEOUT = Duration.ofMinutes(10);
    private static final ObjectMapper JSON = new ObjectMapper();

    private static KindEnvironment shared;

    private final Path kubeconfig;
    private final String context;
    private final String kubectl;
    private final Path workDirectory;
    private final List<Process> portForwards = new ArrayList<>();

    private KindEnvironment(Path kubeconfig, String context, String kubectl, Path workDirectory) {
        this.kubeconfig = kubeconfig;
        this.context = context;
        this.kubectl = kubectl;
        this.workDirectory = workDirectory;
    }

    static synchronized KindEnvironment shared() throws IOException, InterruptedException {
        if (shared == null) {
            shared = connect();
        }
        return shared;
    }

    static KindEnvironment connect() throws IOException, InterruptedException {
        KindEnvironment environment = fromSystemProperties();
        Runtime.getRuntime().addShutdownHook(new Thread(environment::stopForwarding));
        try {
            environment.requireRunningCluster();
            environment.forward("claim-check-proxy", 9192, 9193, 9194, 9195);
            environment.forward("kafka", 9092);
        }
        catch (Throwable failure) {
            environment.stopForwarding();
            throw failure;
        }
        return environment;
    }

    private static KindEnvironment fromSystemProperties() throws IOException {
        Path kubeconfig = Path.of(requiredProperty("claimcheck.e2e.kubeconfig"));
        String context = requiredProperty("claimcheck.e2e.context");
        if (!context.startsWith("kind-")) {
            throw new IllegalStateException("the end-to-end tests only use a kind context, not '" + context + "'");
        }
        if (!Files.isRegularFile(kubeconfig)) {
            throw new IllegalStateException("kubeconfig " + kubeconfig + " does not exist; run deploy/kind/up.sh first");
        }
        return new KindEnvironment(kubeconfig, context, System.getProperty("claimcheck.e2e.kubectl", "kubectl"),
                Files.createTempDirectory("claim-check-e2e"));
    }

    private static String requiredProperty(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("system property " + name + " is not set; run the tests with ./gradlew e2eKind");
        }
        return value;
    }

    private void requireRunningCluster() throws IOException, InterruptedException {
        Output deployments = kubectl("get", "deployments", "--output", "name");
        if (deployments.exitCode() != 0 || !deployments.text().contains("claim-check-proxy")) {
            throw new IllegalStateException("the kind cluster " + context + " is not running or is not deployed; run deploy/kind/up.sh first: "
                    + deployments.stderr());
        }
    }

    Output kubectl(String... arguments) throws IOException, InterruptedException {
        return kubectl(null, arguments);
    }

    Output kubectl(byte[] standardInput, String... arguments) throws IOException, InterruptedException {
        Path out = Files.createTempFile(workDirectory, "kubectl", ".out");
        Path err = Files.createTempFile(workDirectory, "kubectl", ".err");
        Process process = kubectlProcess(arguments).redirectOutput(out.toFile()).redirectError(err.toFile()).start();
        try (var stdin = process.getOutputStream()) {
            if (standardInput != null) {
                stdin.write(standardInput);
            }
        }
        if (!process.waitFor(COMMAND_TIMEOUT.toSeconds(), TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("kubectl " + String.join(" ", arguments) + " did not finish within " + COMMAND_TIMEOUT);
        }
        return new Output(process.exitValue(), Files.readAllBytes(out), Files.readString(err));
    }

    private String successfulOutputOf(String... arguments) throws IOException, InterruptedException {
        return kubectl(arguments).requireSuccess().text();
    }

    private ProcessBuilder kubectlProcess(String... arguments) {
        List<String> command = new ArrayList<>(baseCommand());
        command.addAll(Arrays.asList(arguments));
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.environment().remove("KUBECONFIG");
        return builder;
    }

    private List<String> baseCommand() {
        return List.of(kubectl, "--kubeconfig", kubeconfig.toString(), "--context", context, "--namespace", NAMESPACE);
    }

    Output inLocalstack(String... command) throws IOException, InterruptedException {
        return inLocalstack(null, command);
    }

    Output inLocalstack(byte[] standardInput, String... command) throws IOException, InterruptedException {
        List<String> arguments = new ArrayList<>(List.of("exec"));
        if (standardInput != null) {
            arguments.add("--stdin");
        }
        arguments.addAll(List.of("deploy/localstack", "--"));
        arguments.addAll(Arrays.asList(command));
        return kubectl(standardInput, arguments.toArray(String[]::new));
    }

    OptionalLong objectSize(String key) throws IOException, InterruptedException {
        Output head = s3api("head-object", "--key", key, "--query", "ContentLength", "--output", "text");
        if (head.exitCode() == 0) {
            return OptionalLong.of(Long.parseLong(head.text().trim()));
        }
        if (head.stderr().contains("Not Found") || head.stderr().contains("404")) {
            return OptionalLong.empty();
        }
        throw new AssertionError("could not look up an object in the bucket: " + head.stderr());
    }

    List<String> objectKeysFor(String topic) throws IOException, InterruptedException {
        String text = s3api("list-objects-v2", "--prefix", KEY_PREFIX + topic + "/", "--query", "Contents[].Key", "--output", "text")
                .requireSuccess().text().trim();
        return text.isEmpty() || text.equals("None") ? List.of() : Arrays.asList(text.split("\\s+"));
    }

    void deleteObject(String key) throws IOException, InterruptedException {
        s3api("delete-object", "--key", key).requireSuccess();
    }

    void putObject(String key, byte[] content) throws IOException, InterruptedException {
        inLocalstack(content, "awslocal", "s3", "cp", "-", "s3://" + BUCKET + "/" + key).requireSuccess();
    }

    private Output s3api(String operation, String... arguments) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of("awslocal", "s3api", operation, "--bucket", BUCKET));
        command.addAll(Arrays.asList(arguments));
        return inLocalstack(command.toArray(String[]::new));
    }

    static String objectKey(String topic, byte[] value) {
        return KEY_PREFIX + topic + "/" + sha256Hex(value);
    }

    static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String sha256Hex(byte[] value) {
        return HexFormat.of().formatHex(sha256(value));
    }

    void whileLocalstackIsStopped(Scenario scenario) throws Exception {
        try {
            scaleLocalstack(0);
            scenario.run();
        }
        finally {
            scaleLocalstack(1);
        }
    }

    void scaleLocalstack(int replicas) throws IOException, InterruptedException {
        kubectl("scale", "deployment/localstack", "--replicas=" + replicas).requireSuccess();
        if (replicas == 0) {
            kubectl("wait", "--for=delete", "pod", "--selector=app.kubernetes.io/name=localstack", "--timeout=120s").requireSuccess();
        }
        else {
            kubectl("rollout", "status", "deployment/localstack", "--timeout=300s").requireSuccess();
        }
    }

    String proxyLogs() throws IOException, InterruptedException {
        return successfulOutputOf("logs", "deployment/claim-check-proxy", "--tail=-1");
    }

    void assertProxyLogsDoNotExpose(byte[] value) throws IOException, InterruptedException {
        String logs = proxyLogs();
        assertFalse(logs.contains(E2eKafka.PAYLOAD_MARKER), "the proxy log contains record payload");
        assertFalse(logs.contains(sha256Hex(value)), "the proxy log contains a value digest, so possibly a full object key");
    }

    String proxyPodIdentity() throws IOException, InterruptedException {
        return successfulOutputOf("get", "pods", "--selector=" + PROXY_LABEL, "--output",
                "jsonpath={.items[0].metadata.uid}/{.items[0].status.containerStatuses[0].restartCount}");
    }

    String mappingsYaml() throws IOException, InterruptedException {
        return successfulOutputOf("get", "configmap", MAPPINGS_CONFIG_MAP, "--output", "jsonpath={.data.mappings\\.yaml}");
    }

    void replaceMappings(String yaml) throws IOException, InterruptedException {
        Path patch = Files.createTempFile(workDirectory, "mappings-patch", ".json");
        Files.writeString(patch, JSON.writeValueAsString(Map.of("data", Map.of(MAPPINGS_KEY, yaml))));
        kubectl("patch", "configmap", MAPPINGS_CONFIG_MAP, "--type", "merge", "--patch-file", patch.toString()).requireSuccess();
    }

    private void forward(String service, int... ports) throws IOException, InterruptedException {
        List<String> arguments = new ArrayList<>(List.of("port-forward", "service/" + service));
        Arrays.stream(ports).forEach(port -> arguments.add(port + ":" + port));
        Path log = Files.createTempFile(workDirectory, "port-forward-" + service, ".log");
        Process process = kubectlProcess(arguments.toArray(String[]::new)).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        portForwards.add(process);
        Awaitility.await("port forward to " + service)
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> {
                    String output = readQuietly(log);
                    if (!process.isAlive()) {
                        throw new IllegalStateException("kubectl port-forward to " + service + " exited; are the local ports free? " + output);
                    }
                    return Arrays.stream(ports).allMatch(port -> output.contains("Forwarding from 127.0.0.1:" + port));
                });
    }

    private static String readQuietly(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void stopForwarding() {
        portForwards.forEach(Process::destroy);
    }

    @FunctionalInterface
    interface Scenario {

        void run() throws Exception;
    }

    record Output(int exitCode, byte[] stdout, String stderr) {

        String text() {
            return new String(stdout, StandardCharsets.UTF_8);
        }

        Output requireSuccess() {
            if (exitCode != 0) {
                throw new AssertionError("kubectl exited with status " + exitCode + ": " + stderr);
            }
            return this;
        }
    }
}
