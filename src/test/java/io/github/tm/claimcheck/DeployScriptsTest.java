/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Runs the scripts under {@code deploy/} against stand-ins for {@code docker}, {@code kind}, and
 * {@code kubectl}, because a script that reports success after a failed step, or that deploys an
 * image other than the one the manifests name, is found only by someone who runs it against a
 * cluster, and {@code ./gradlew check} must not need one.
 */
class DeployScriptsTest {

    private static final String OVERLAP_SUCCESS_LINE = "No class in";
    private static final String SMOKE_SUCCESS_LINE = "PASS";
    private static final String CLUSTER = "claim-check";
    private static final Pattern MEASUREMENT_ROW = Pattern.compile("(?m)^1 \\d+ \\d+ \\d+ \\d+ \\d+$");
    private static final String PLUGIN = "plugin";
    private static final String PROXY = "proxy";
    private static final String PRODUCER_REPORTS_A_LATENCY = "reports-a-latency";
    private static final Map<String, String> STALE_IMAGE_OVERRIDE = Map.of("IMAGE", "stale-override:0");
    private static final Pattern PROXY_IMAGE_IN_MANIFEST = Pattern.compile("image:\\s*(claim-check-proxy:\\S+)");
    private static final String STUB_SCRIPTS = "/deploy-stubs/";

    private static final List<String> INHERITED_ENVIRONMENT = List.of("TMPDIR", "LANG", "LC_ALL");

    private static Path deployDirectory;

    @TempDir
    Path workDirectory;

    private Path stubBin;
    private Path callsLog;
    private Path podTmp;

    @BeforeAll
    static void locateTheDeployDirectory() {
        assumeFalse(System.getProperty("os.name").toLowerCase().contains("win"), "the deploy scripts are POSIX shell scripts");
        String property = System.getProperty("claimcheck.deployDirectory");
        assertTrue(property != null && !property.isBlank(), "system property claimcheck.deployDirectory must name the deploy directory");
        deployDirectory = Path.of(property);
    }

    @BeforeEach
    void createTheStubDirectories() throws IOException {
        stubBin = Files.createDirectories(workDirectory.resolve("stub-bin"));
        podTmp = Files.createDirectories(workDirectory.resolve("pod-tmp"));
        callsLog = workDirectory.resolve("calls.log");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stubScripts")
    void everyStubScriptIsValidShell(String name, Path script) throws Exception {
        checkSyntaxOf(script).assertSucceeded();
    }

    static Stream<Arguments> stubScripts() throws Exception {
        try (var scripts = Files.list(Path.of(DeployScriptsTest.class.getResource(STUB_SCRIPTS).toURI()))) {
            var found = scripts.sorted().map(script -> arguments(script.getFileName().toString(), script)).toList();
            assertFalse(found.isEmpty(), "no stub scripts found under " + STUB_SCRIPTS);
            return found.stream();
        }
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            no class is in both places                  | claim-check.jar                             | io/github/tm/ClaimCheck.class | kroxylicious-runtime.jar                    | io/kroxylicious/Proxy.class
            a JAR with the same name in both places    | kroxylicious-kafka-message-tools-0.25.0.jar | io/kroxylicious/Tools.class   | kroxylicious-kafka-message-tools-0.25.0.jar | io/kroxylicious/Tools.class
            """)
    void overlapCheckPassesWhenNoClassIsSuppliedByTwoDifferentJars(String scenario, String pluginJar, String pluginClass, String proxyJar,
                                                                   String proxyClass)
            throws Exception {
        Path plugin = jarDirectory(PLUGIN, pluginJar, pluginClass);
        installDockerThatSuppliesProxyLibraries(jarDirectory(PROXY, proxyJar, proxyClass));

        runOverlapCheck(plugin).assertSucceeded().assertOutputContains(OVERLAP_SUCCESS_LINE);
    }

    @Test
    void overlapCheckFailsWhenTheSameClassIsInDifferentJars() throws Exception {
        Path plugin = jarDirectory(PLUGIN, "commons-codec-1.17.1.jar", "org/apache/commons/codec/Hex.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory(PROXY, "commons-codec-1.19.0.jar", "org/apache/commons/codec/Hex.class"));

        assertOverlapCheckFailed(runOverlapCheck(plugin), "shadows or is shadowed by");
    }

    @ParameterizedTest(name = "in the {0} directory")
    @ValueSource(strings = { PLUGIN, PROXY })
    void overlapCheckFailsWhenAJarCannotBeListed(String directoryHoldingTheCorruptJar) throws Exception {
        Path plugin = installAPluginAndAProxyWithOneJarEach();
        Files.writeString(workDirectory.resolve(directoryHoldingTheCorruptJar).resolve("corrupt.jar"), "this is not a zip archive");

        assertOverlapCheckFailed(runOverlapCheck(plugin), "Cannot list the entries of");
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the plugin directory does not exist | false
            the plugin directory holds no JAR   | true
            """)
    void overlapCheckFailsWhenThePluginDirectoryHoldsNoJar(String scenario, boolean directoryExists) throws Exception {
        installAPluginAndAProxyWithOneJarEach();
        Path pluginDirectory = workDirectory.resolve("plugin-without-a-jar");
        if (directoryExists) {
            Files.createDirectories(pluginDirectory);
        }

        assertOverlapCheckFailed(runOverlapCheck(pluginDirectory), "No JAR found");
    }

    @Test
    void aScriptSeesOnlyTheSettingsTheTestGivesItAndNotTheCallersEnvironment() {
        Map<String, String> callersEnvironment = Map.of(
                "SMALL_BYTES", "0",
                "LARGE_BYTES", "abc",
                "RUNS", "0",
                "KUBE_CONTEXT", "some-other-cluster",
                "KUBECONFIG", "/home/someone/.kube/config",
                "TMPDIR", "/var/tmp");

        Map<String, String> environment = environmentOfAScript(callersEnvironment, Map.of("RUNS", "1"));

        assertEquals(Map.of("RUNS", "1", "TMPDIR", "/var/tmp"), environment);
    }

    @Test
    void upLoadsAndDeploysTheProxyImageThatTheManifestsName() throws Exception {
        Path repository = repositoryWithStubsForUp();

        runUp(repository, STALE_IMAGE_OVERRIDE).assertSucceeded();

        String proxyImage = proxyImageNamedByTheManifest(repository);
        List<String> calls = calls();
        assertTrue(calls.contains("build-image " + proxyImage), calls.toString());
        assertTrue(calls.contains("kind load docker-image " + proxyImage + " --name " + CLUSTER), calls.toString());
        assertFalse(calls.stream().anyMatch(call -> call.contains("stale-override")), calls.toString());
    }

    @Test
    void upPullsOnlyTheImagesThatTheProxyImageDependsOn() throws Exception {
        Path repository = repositoryWithStubsForUp();

        runUp(repository, STALE_IMAGE_OVERRIDE).assertSucceeded();

        assertEquals(List.of("docker pull apache/kafka:4.3.1", "docker pull localstack/localstack:4.9"), callsStartingWith("docker pull "));
    }

    @Test
    void upFailsBeforeCreatingAClusterWhenTheManifestsNameNoProxyImage() throws Exception {
        Path repository = repositoryWithStubsForUp();
        Path proxyManifest = repository.resolve("deploy/kind/claim-check-proxy.yaml");
        Files.writeString(proxyManifest, Files.readString(proxyManifest).replace("claim-check-proxy:", "example/proxy:"));

        runUp(repository, Map.of()).assertFailedWith("does not reference a claim-check-proxy image");

        assertTrue(callsStartingWith("kind create").isEmpty(), "no cluster may be created");
    }

    @Test
    void smokeTestPassesWhenTheBucketHoldsTheExpectedObjects() throws Exception {
        installKubectlForSmokeTest(null);

        runSmokeTest(Map.of()).assertSucceeded()
                .assertOutputContains("ok: three values restored through the proxy")
                .assertOutputContains(SMOKE_SUCCESS_LINE);

        List<String> kubectlCalls = callsStartingWith("kubectl ");
        assertEquals(3, kubectlCalls.size(), kubectlCalls.toString());
        assertTrue(kubectlCalls.stream().allMatch(call -> call.contains("--kubeconfig " + kubeconfig() + " --context kind-" + CLUSTER)),
                "every kubectl call must name the private kubeconfig and the kind context: " + kubectlCalls);
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            every exec into LocalStack fails      | deploy/localstack | could not compute the expected object keys
            the computation of the expected keys  | sha256sum         | could not compute the expected object keys
            the listing of the bucket             | awslocal          | listing the bucket failed or found no object
            """)
    void smokeTestFailsInsteadOfPassingWhenTheBucketCannotBeInspected(String scenario, String failingArgument, String expectedMessage)
            throws Exception {
        installKubectlForSmokeTest(failingArgument);

        assertSmokeTestFailed(runSmokeTest(Map.of()), expectedMessage);
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the first byte of the first restored value is NUL           | NUL_IN_RECORD_1     | 1    | record 1 restored by the proxy was altered
            a middle byte of the first restored value is NUL            | NUL_IN_RECORD_1     | 500  | record 1 restored by the proxy was altered
            a middle byte of the second restored value is NUL           | NUL_IN_RECORD_2     | 600  | record 2 restored by the proxy was altered
            the last byte of the third restored value is NUL            | NUL_IN_RECORD_3     | 5000 | record 3 restored by the proxy was altered
            a middle byte of the value left inline on the broker is NUL | NUL_IN_BROKER_VALUE | 500  | the value at the threshold on the broker was altered
            the first restored value is one byte short                  | LENGTH_OF_RECORD_1  | 1023 | record 1 restored by the proxy has the wrong length
            """)
    void smokeTestFailsWhenARestoredOrInlineValueIsNotExactlyTheExpectedOne(String scenario, String variable, String value,
                                                                           String expectedMessage)
            throws Exception {
        installKubectlForSmokeTest(null);

        assertSmokeTestFailed(runSmokeTest(Map.of(variable, value)), expectedMessage);
    }

    @Test
    void measurementPrintsOneRowPerRunWhenEveryStepSucceeds() throws Exception {
        installKubectlForMeasurement(null);

        var result = runMeasurement(PRODUCER_REPORTS_A_LATENCY, Map.of()).assertSucceeded();

        assertTrue(result.output().contains("\n1 133 133 0 9 7\n"),
                "cold, warm, their difference, the load's median window maximum outside the first use, and its maximum during it: " + result.output());
        assertTrue(MEASUREMENT_ROW.matcher(result.output()).find(), result.output());
        result.assertOutputContains("Created AWS clients for region=eu-west-1");
        assertEveryCreatedTopicWasDeleted();
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the producer exits with an error                            | exits-with-an-error                  | the producer exited with an error
            the producer exits without reporting a record               | reports-no-record                    | the producer did not report one record sent
            the background load reports no latency                      | load-reports-nothing                 | the background load reported no latency
            the background load fails after reporting latency           | load-fails-after-reporting           | the background load producer exited with status 1
            the load reports nothing while the first large produce runs | load-reports-only-outside-the-window | the background load reported no latency while the first large produce ran
            the load reports nothing outside the first large produce    | load-reports-only-inside-the-window  | the background load reported no latency outside the first large produce
            a background send fails but the load still exits normally   | load-loses-a-record-but-exits-normally | the background load did not report all 1500 records sent
            """)
    void measurementFailsInsteadOfReportingAZeroWhenAProducerFails(String scenario, String behaviour, String expectedMessage) throws Exception {
        installKubectlForMeasurement(null);

        assertMeasurementFailed(runMeasurement(behaviour, Map.of()), expectedMessage);
    }

    @Test
    void measurementRefusesAProxyWithSeveralReplicasBeforeRestartingIt() throws Exception {
        installKubectlForMeasurement(null);

        assertMeasurementFailed(runMeasurement(PRODUCER_REPORTS_A_LATENCY, Map.of("PROXY_REPLICAS", "3")), "has 3 replicas");

        assertTrue(callsContaining("rollout restart").isEmpty(), "the proxy must not be restarted: " + calls());
    }

    @Test
    void measurementStopsTheBackgroundLoadAndDeletesWhatItCreatedWhenAProduceFails() throws Exception {
        installKubectlForMeasurement(null);

        var result = runMeasurement("produce-fails-while-the-load-runs", Map.of());

        assertMeasurementFailed(result, "the producer exited with an error");
        long loadProducer = Long.parseLong(Files.readString(podTmp.resolve("load.pid")).trim());
        try {
            assertFalse(ProcessHandle.of(loadProducer).map(ProcessHandle::isAlive).orElse(false),
                    "the background load must not keep running after the measurement failed");
        }
        finally {
            ProcessHandle.of(loadProducer).ifPresent(ProcessHandle::destroyForcibly);
        }
        assertFalse(Files.exists(podTmp.resolve("first-use-load.txt")), "the load's samples must not survive into the next run");
        assertFalse(Files.exists(podTmp.resolve("first-use-load.status")), "the load's exit status must not survive into the next run");
        assertEveryCreatedTopicWasDeleted();
    }

    @ParameterizedTest(name = "{0}={1}")
    @CsvSource(delimiter = '|', textBlock = """
            LARGE_BYTES | abc
            LARGE_BYTES | 0
            LARGE_BYTES | -1
            LARGE_BYTES | 1.5
            LARGE_BYTES | 010
            SMALL_BYTES | ten
            RUNS        | 0
            """)
    void measurementRejectsASizeOrRunCountThatIsNotAPositiveWholeNumberBeforeTouchingTheCluster(String variable, String value) throws Exception {
        installKubectlForMeasurement(null);

        assertMeasurementFailed(runMeasurement(PRODUCER_REPORTS_A_LATENCY, Map.of(variable, value)), variable + " must be a positive whole number");

        assertTrue(callsStartingWith("kubectl ").isEmpty(), "no cluster call may be made: " + calls());
    }

    @ParameterizedTest(name = "a large value of {0} bytes")
    @CsvSource(delimiter = '|', textBlock = """
            5000     | 1053576  | 33554432
            2000000  | 3048576  | 33554432
            20000000 | 21048576 | 42097152
            """)
    void measurementRaisesTheProducerLimitsSoThatTheLargeValueIsNotBlockedByTheKafkaDefaults(String largeBytes, String maxRequestSize,
                                                                                            String bufferMemory)
            throws Exception {
        installKubectlForMeasurement(null);

        runMeasurement(PRODUCER_REPORTS_A_LATENCY, Map.of("LARGE_BYTES", largeBytes)).assertSucceeded();

        List<String> largeProduces = Files.readAllLines(podTmp.resolve("producer-args.log")).stream()
                .filter(line -> line.contains("--record-size " + largeBytes + " ")).toList();
        assertEquals(2, largeProduces.size(), "the cold and the warm produce: " + largeProduces);
        for (String produce : largeProduces) {
            assertTrue(produce.contains("max.request.size=" + maxRequestSize), "room for the value and the record overhead: " + produce);
            assertTrue(produce.contains("buffer.memory=" + bufferMemory), "a buffer that holds at least two such requests: " + produce);
        }
    }

    @Test
    void measurementPrintsNoRowWhenTheToolsPodFails() throws Exception {
        installKubectlForMeasurement("exec -i deploy/kafka");

        assertMeasurementFailed(runMeasurement(PRODUCER_REPORTS_A_LATENCY, Map.of()), "stub: kubectl failed");
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the proxy pods cannot be listed | get pods | could not list the proxy pods
            the proxy log cannot be read    | logs     | could not read the log of
            """)
    void measurementFailsWhenItCannotReadTheProxyAfterTheRuns(String scenario, String failingArgument, String expectedMessage) throws Exception {
        installKubectlForMeasurement(failingArgument);

        runMeasurement(PRODUCER_REPORTS_A_LATENCY, Map.of()).assertFailedWith(expectedMessage);
    }

    private void assertEveryCreatedTopicWasDeleted() throws IOException {
        List<String> topicCommands = Files.readAllLines(podTmp.resolve("topics.log"));
        List<String> created = topicsNamedBy(topicCommands, "--create");
        List<String> deleted = topicsNamedBy(topicCommands, "--delete");
        assertEquals(2, created.size(), "the topic and the topic of the background load: " + topicCommands);
        assertEquals(created.stream().sorted().toList(), deleted.stream().sorted().toList(), "every topic the run created must be deleted: " + topicCommands);
    }

    private static List<String> topicsNamedBy(List<String> topicCommands, String operation) {
        return topicCommands.stream()
                .filter(command -> command.contains(operation + " "))
                .map(command -> command.replaceFirst(".*--topic (\\S+).*", "$1"))
                .toList();
    }

    private static void assertOverlapCheckFailed(Result result, String message) {
        result.assertFailedWith(message).assertOutputDoesNotContain(OVERLAP_SUCCESS_LINE);
    }

    private static void assertSmokeTestFailed(Result result, String message) {
        result.assertFailedWith(message).assertOutputDoesNotContain(SMOKE_SUCCESS_LINE);
    }

    private static void assertMeasurementFailed(Result result, String message) {
        result.assertFailedWith(message).assertPrintsNoMeasurementRow();
    }

    private Result runOverlapCheck(Path pluginDirectory) throws IOException, InterruptedException {
        return run(Map.of(), deployDirectory.resolve("docker/check-classpath-overlap.sh").toString(), "quay.io/example/proxy:0", pluginDirectory.toString());
    }

    private Result runUp(Path repository, Map<String, String> environment) throws IOException, InterruptedException {
        return run(withTheStubbedKubeconfig(environment), repository.resolve("deploy/kind/up.sh").toString());
    }

    private Result runSmokeTest(Map<String, String> corruption) throws IOException, InterruptedException {
        Path kafkaBin = installKafkaTools(Map.of(
                "kafka-console-producer.sh", "cat >/dev/null\n",
                "kafka-console-consumer.sh", stubScript("smoke-consumer.sh")));
        return runPodScript("smoke.sh", kafkaBin, corruption);
    }

    private Result runMeasurement(String producerBehaviour, Map<String, String> extraEnvironment) throws IOException, InterruptedException {
        Path kafkaBin = installKafkaTools(Map.of("kafka-producer-perf-test.sh", stubScript("measurement-producer.sh")));
        installMeasurementClock();
        Map<String, String> environment = new HashMap<>(Map.of("RUNS", "1", "PRODUCER_BEHAVIOUR", producerBehaviour));
        environment.putAll(extraEnvironment);
        return runPodScript("measure-first-use.sh", kafkaBin, environment);
    }

    private Result runPodScript(String script, Path kafkaBin, Map<String, String> environment) throws IOException, InterruptedException {
        Map<String, String> withPodTools = withTheStubbedKubeconfig(environment);
        withPodTools.put("KAFKA_BIN", kafkaBin.toString());
        withPodTools.put("POD_TMP", podTmp.toString());
        return run(withPodTools, deployDirectory.resolve("kind").resolve(script).toString());
    }

    private Map<String, String> withTheStubbedKubeconfig(Map<String, String> environment) {
        Map<String, String> withKubeconfig = new HashMap<>(environment);
        withKubeconfig.put("KUBECONFIG_FILE", kubeconfig().toString());
        return withKubeconfig;
    }

    private Path kubeconfig() {
        return workDirectory.resolve("kubeconfig/config");
    }

    private static Result checkSyntaxOf(Path script) throws IOException, InterruptedException {
        var process = new ProcessBuilder("sh", "-n", script.toString()).redirectErrorStream(true).start();
        var output = new String(process.getInputStream().readAllBytes(), UTF_8);
        return new Result(process.waitFor(), output);
    }

    private Result run(Map<String, String> environment, String script, String... arguments) throws IOException, InterruptedException {
        Path outputFile = Files.createTempFile(workDirectory, "output", ".txt");
        List<String> command = new ArrayList<>(List.of("sh", script));
        command.addAll(List.of(arguments));
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(outputFile.toFile());
        Map<String, String> scriptEnvironment = environmentOfAScript(System.getenv(), environment);
        scriptEnvironment.put("CLUSTER_NAME", CLUSTER);
        scriptEnvironment.put("PATH", stubBin + File.pathSeparator + System.getenv("PATH"));
        scriptEnvironment.put("CALLS_LOG", callsLog.toString());
        builder.environment().clear();
        builder.environment().putAll(scriptEnvironment);
        var process = builder.start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("the script did not finish within 60 seconds: " + Files.readString(outputFile));
        }
        return new Result(process.exitValue(), Files.readString(outputFile));
    }

    static Map<String, String> environmentOfAScript(Map<String, String> callersEnvironment, Map<String, String> settings) {
        Map<String, String> environment = new HashMap<>();
        for (String inherited : INHERITED_ENVIRONMENT) {
            if (callersEnvironment.containsKey(inherited)) {
                environment.put(inherited, callersEnvironment.get(inherited));
            }
        }
        environment.putAll(settings);
        return environment;
    }

    private List<String> calls() throws IOException {
        return Files.exists(callsLog) ? Files.readAllLines(callsLog) : List.of();
    }

    private List<String> callsStartingWith(String prefix) throws IOException {
        return calls().stream().filter(call -> call.startsWith(prefix)).toList();
    }

    private List<String> callsContaining(String text) throws IOException {
        return calls().stream().filter(call -> call.contains(text)).toList();
    }

    private Path jarDirectory(String name, String jarName, String... entries) throws IOException {
        Path directory = Files.createDirectories(workDirectory.resolve(name));
        writeJar(directory.resolve(jarName), entries);
        return directory;
    }

    private static void writeJar(Path jar, String... entries) throws IOException {
        try (var out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (String entry : entries) {
                out.putNextEntry(new ZipEntry(entry));
                out.write(1);
                out.closeEntry();
            }
        }
    }

    private Path installAPluginAndAProxyWithOneJarEach() throws IOException {
        Path plugin = jarDirectory(PLUGIN, "claim-check.jar", "io/github/tm/ClaimCheck.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory(PROXY, "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));
        return plugin;
    }

    private void installDockerThatSuppliesProxyLibraries(Path proxyLibraries) throws IOException {
        installStubFromScripts("docker", Map.of("PROXY_LIBRARIES", proxyLibraries.toString()), "docker-supplying-proxy-libraries.sh");
    }

    private Path repositoryWithStubsForUp() throws IOException {
        Path repository = Files.createDirectories(workDirectory.resolve("repository"));
        Path kind = Files.createDirectories(repository.resolve("deploy/kind"));
        try (var manifests = Files.list(deployDirectory.resolve("kind"))) {
            for (Path source : manifests.toList()) {
                Files.copy(source, kind.resolve(source.getFileName()));
            }
        }
        Path docker = Files.createDirectories(repository.resolve("deploy/docker"));
        writeExecutable(docker.resolve("build-image.sh"), "echo \"build-image $*\" >> \"$CALLS_LOG\"\n");
        installStub("kind", """
                echo "kind $*" >> "$CALLS_LOG"
                if [ "$1 $2" = "get clusters" ]; then echo claim-check; fi
                """);
        installStub("kubectl", """
                echo "kubectl $*" >> "$CALLS_LOG"
                if [ "$1" = kustomize ]; then
                  for manifest in namespace kafka localstack claim-check-proxy; do cat "$2/$manifest.yaml"; done
                fi
                """);
        installStub("docker", """
                echo "docker $*" >> "$CALLS_LOG"
                if [ "$1 $2" = "image inspect" ]; then exit 1; fi
                """);
        return repository;
    }

    private Path installKafkaTools(Map<String, String> toolBodies) throws IOException {
        Path kafkaBin = Files.createDirectories(workDirectory.resolve("kafka-bin"));
        writeExecutable(kafkaBin.resolve("kafka-topics.sh"), "echo \"$*\" >> \"$POD_TMP/topics.log\"\n");
        for (var tool : toolBodies.entrySet()) {
            writeExecutable(kafkaBin.resolve(tool.getKey()), tool.getValue());
        }
        return kafkaBin;
    }

    private void installMeasurementClock() throws IOException {
        installStub("sleep", """
                case "$1" in
                  10) exit 0 ;;
                  *) exec /bin/sleep "$@" ;;
                esac
                """);
        installStub("date", """
                if [ "$1" = "+%s%N" ]; then
                  exec perl -MTime::HiRes=gettimeofday -e '($seconds, $microseconds) = gettimeofday; printf "%d%06d000\\n", $seconds, $microseconds'
                fi
                exec /bin/date "$@"
                """);
    }

    private void installKubectlForSmokeTest(String failingArgument) throws IOException {
        installKubectlThatRunsPodScriptsLocally(failingArgument, "cluster-queries-of-the-smoke-test.sh");
    }

    private void installKubectlForMeasurement(String failingArgument) throws IOException {
        installKubectlThatRunsPodScriptsLocally(failingArgument, "cluster-queries-of-the-measurement.sh");
    }

    private void installKubectlThatRunsPodScriptsLocally(String failingArgument, String clusterQueries) throws IOException {
        installStubFromScripts("kubectl", Map.of("FAILING_ARGUMENT", failingArgument == null ? "" : failingArgument),
                clusterQueries, "kubectl-running-pod-scripts-locally.sh");
    }

    private void installStubFromScripts(String name, Map<String, String> variables, String... scripts) throws IOException {
        var stub = new StringBuilder();
        variables.forEach((variable, value) -> stub.append(variable).append('=').append(shellQuoted(value)).append('\n'));
        for (String script : scripts) {
            stub.append(stubScript(script));
        }
        installStub(name, stub.toString());
    }

    private static String shellQuoted(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    private static String stubScript(String name) throws IOException {
        try (var script = DeployScriptsTest.class.getResourceAsStream(STUB_SCRIPTS + name)) {
            assertNotNull(script, "missing stub script " + STUB_SCRIPTS + name);
            return new String(script.readAllBytes(), UTF_8);
        }
    }

    private void installStub(String name, String body) throws IOException {
        writeExecutable(stubBin.resolve(name), body);
    }

    private static void writeExecutable(Path file, String body) throws IOException {
        Files.writeString(file, "#!/bin/sh\n" + body, UTF_8);
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rwxr-xr-x"));
    }

    private static String proxyImageNamedByTheManifest(Path repository) {
        try {
            var matcher = PROXY_IMAGE_IN_MANIFEST.matcher(Files.readString(repository.resolve("deploy/kind/claim-check-proxy.yaml")));
            assertTrue(matcher.find(), "the proxy manifest must name a claim-check-proxy image");
            return matcher.group(1);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private record Result(int exitCode, String output) {

        Result assertSucceeded() {
            assertEquals(0, exitCode, output);
            return this;
        }

        Result assertFailedWith(String message) {
            assertNotEquals(0, exitCode, output);
            return assertOutputContains(message);
        }

        Result assertOutputContains(String text) {
            assertTrue(output.contains(text), output);
            return this;
        }

        Result assertOutputDoesNotContain(String text) {
            assertFalse(output.contains(text), "'" + text + "' must not appear: " + output);
            return this;
        }

        Result assertPrintsNoMeasurementRow() {
            assertFalse(MEASUREMENT_ROW.matcher(output).find(), "a failed run must not print a measurement row: " + output);
            return this;
        }
    }
}
