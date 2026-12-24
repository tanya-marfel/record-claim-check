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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * Runs the scripts under {@code deploy/} against stand-ins for {@code docker}, {@code kind}, and
 * {@code kubectl}, because a script that reports success after a failed step, or that deploys an
 * image other than the one the manifests name, is found only by someone who runs it against a
 * cluster, and {@code ./gradlew check} must not need one.
 */
class DeployScriptsTest {

    private static final String SUCCESS_LINE = "No class in";
    private static final String CLUSTER = "claim-check";
    private static final Pattern MEASUREMENT_ROW = Pattern.compile("(?m)^1 \\d+ \\d+ \\d+ \\d+ \\d+$");
    private static final String PLUGIN = "plugin";
    private static final String PROXY = "proxy";
    private static final Pattern PROXY_IMAGE_IN_MANIFEST = Pattern.compile("image:\\s*(claim-check-proxy:\\S+)");

    private static Path deployDirectory;

    @TempDir
    Path workDirectory;

    private Path stubBin;
    private Path callsLog;

    @BeforeAll
    static void locateTheDeployDirectory() {
        assumeFalse(System.getProperty("os.name").toLowerCase().contains("win"), "the deploy scripts are POSIX shell scripts");
        String property = System.getProperty("claimcheck.deployDirectory");
        assertTrue(property != null && !property.isBlank(), "system property claimcheck.deployDirectory must name the deploy directory");
        deployDirectory = Path.of(property);
    }

    @BeforeEach
    void createStubBin() throws IOException {
        stubBin = Files.createDirectories(workDirectory.resolve("stub-bin"));
        callsLog = workDirectory.resolve("calls.log");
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

        Result result = runOverlapCheck(plugin);

        assertEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(SUCCESS_LINE), result.output());
    }

    @Test
    void overlapCheckFailsWhenTheSameClassIsInDifferentJars() throws Exception {
        Path plugin = jarDirectory(PLUGIN, "commons-codec-1.17.1.jar", "org/apache/commons/codec/Hex.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory(PROXY, "commons-codec-1.19.0.jar", "org/apache/commons/codec/Hex.class"));

        assertFailedWith(runOverlapCheck(plugin), "shadows or is shadowed by");
    }

    @ParameterizedTest(name = "in the {0} directory")
    @ValueSource(strings = { PLUGIN, PROXY })
    void overlapCheckFailsWhenAJarCannotBeListed(String directoryHoldingTheCorruptJar) throws Exception {
        Path plugin = jarDirectory(PLUGIN, "claim-check.jar", "io/github/tm/ClaimCheck.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory(PROXY, "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));
        Files.writeString(workDirectory.resolve(directoryHoldingTheCorruptJar).resolve("corrupt.jar"), "this is not a zip archive");

        assertFailedWith(runOverlapCheck(plugin), "Cannot list the entries of");
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the plugin directory does not exist | false
            the plugin directory holds no JAR   | true
            """)
    void overlapCheckFailsWhenThePluginDirectoryHoldsNoJar(String scenario, boolean directoryExists) throws Exception {
        installDockerThatSuppliesProxyLibraries(jarDirectory(PROXY, "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));
        Path pluginDirectory = workDirectory.resolve("plugin-without-a-jar");
        if (directoryExists) {
            Files.createDirectories(pluginDirectory);
        }

        assertFailedWith(runOverlapCheck(pluginDirectory), "No JAR found");
    }

    @Test
    void upLoadsAndDeploysTheProxyImageThatTheManifestsName() throws Exception {
        Path repository = copyOfTheDeployDirectoryWithStubbedImageBuild();
        installStubsForUp();

        Result result = runUp(repository, Map.of("IMAGE", "stale-override:0"));

        String proxyImage = proxyImageNamedByTheManifest(repository);
        List<String> calls = Files.readAllLines(callsLog);
        assertEquals(0, result.exitCode(), result.output());
        assertTrue(calls.contains("build-image " + proxyImage), calls.toString());
        assertTrue(calls.contains("kind load docker-image " + proxyImage + " --name " + CLUSTER), calls.toString());
        assertFalse(calls.stream().anyMatch(call -> call.contains("stale-override")), calls.toString());
    }

    @Test
    void upPullsOnlyTheImagesThatTheProxyImageDependsOn() throws Exception {
        Path repository = copyOfTheDeployDirectoryWithStubbedImageBuild();
        installStubsForUp();

        Result result = runUp(repository, Map.of("IMAGE", "stale-override:0"));

        List<String> pulls = Files.readAllLines(callsLog).stream().filter(call -> call.startsWith("docker pull ")).toList();
        assertEquals(0, result.exitCode(), result.output());
        assertEquals(List.of("docker pull apache/kafka:4.3.1", "docker pull localstack/localstack:4.9"), pulls);
    }

    @Test
    void upFailsBeforeCreatingAClusterWhenTheManifestsNameNoProxyImage() throws Exception {
        Path repository = copyOfTheDeployDirectoryWithStubbedImageBuild();
        Path proxyManifest = repository.resolve("deploy/kind/claim-check-proxy.yaml");
        Files.writeString(proxyManifest, Files.readString(proxyManifest).replace("claim-check-proxy:", "example/proxy:"));
        installStubsForUp();

        Result result = runUp(repository, Map.of());

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("does not reference a claim-check-proxy image"), result.output());
        assertFalse(Files.exists(callsLog) && Files.readString(callsLog).contains("kind create"), "no cluster may be created");
    }

    @Test
    void smokeTestPassesWhenTheBucketHoldsTheExpectedObjects() throws Exception {
        installKubectlForSmokeTest(null);

        Result result = runSmokeTest();

        assertEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("ok: three values restored through the proxy"), result.output());
        assertTrue(result.output().contains("PASS"), result.output());
        List<String> kubectlCalls = Files.readAllLines(callsLog).stream().filter(line -> line.startsWith("kubectl ")).toList();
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

        Result result = runSmokeTest();

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(expectedMessage), result.output());
        assertFalse(result.output().contains("PASS"), result.output());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the first byte of the first restored value is NUL        | NUL_IN_RECORD_1     | 1    | record 1 restored by the proxy was altered
            a middle byte of the first restored value is NUL         | NUL_IN_RECORD_1     | 500  | record 1 restored by the proxy was altered
            a middle byte of the second restored value is NUL        | NUL_IN_RECORD_2     | 600  | record 2 restored by the proxy was altered
            the last byte of the third restored value is NUL         | NUL_IN_RECORD_3     | 5000 | record 3 restored by the proxy was altered
            a middle byte of the value left inline on the broker is NUL | NUL_IN_BROKER_VALUE | 500  | the value at the threshold on the broker was altered
            """)
    void smokeTestFailsWhenARestoredOrInlineValueHoldsANulByteInPlaceOfAnExpectedOne(String scenario, String variable, String position,
                                                                                    String expectedMessage)
            throws Exception {
        installKubectlForSmokeTest(null);

        Result result = runSmokeTest(Map.of(variable, position));

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(expectedMessage), result.output());
        assertFalse(result.output().contains("PASS"), result.output());
    }

    @Test
    void smokeTestFailsWhenARestoredValueIsOneByteShort() throws Exception {
        installKubectlForSmokeTest(null);

        Result result = runSmokeTest(Map.of("LENGTH_OF_RECORD_1", "1023"));

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("record 1 restored by the proxy has the wrong length"), result.output());
        assertFalse(result.output().contains("PASS"), result.output());
    }

    @Test
    void measurementPrintsOneRowPerRunWhenEveryStepSucceeds() throws Exception {
        installKubectlForMeasurement(null);

        Result result = runMeasurement("reports-a-latency");

        assertEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("\n1 133 133 0 9 7\n"),
                "cold, warm, their difference, the load's median window maximum outside the first use, and its maximum during it: " + result.output());
        assertTrue(MEASUREMENT_ROW.matcher(result.output()).find(), result.output());
        assertTrue(result.output().contains("Created AWS clients for region=eu-west-1"), result.output());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the producer exits with an error                  | exits-with-an-error | the producer exited with an error
            the producer exits without reporting a record     | reports-no-record   | the producer did not report one record sent
            the background load reports no latency            | load-reports-nothing | the background load reported no latency
            the background load fails after reporting latency | load-fails-after-reporting | the background load producer exited with status 1
            the load reports nothing while the first large produce runs | load-reports-only-outside-the-window | the background load reported no latency while the first large produce ran
            the load reports nothing outside the first large produce    | load-reports-only-inside-the-window  | the background load reported no latency outside the first large produce
            """)
    void measurementFailsInsteadOfReportingAZeroWhenAProducerFails(String scenario, String behaviour, String expectedMessage) throws Exception {
        installKubectlForMeasurement(null);

        Result result = runMeasurement(behaviour);

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(expectedMessage), result.output());
        assertFalse(MEASUREMENT_ROW.matcher(result.output()).find(), "a failed run must not print a measurement row: " + result.output());
    }

    @Test
    void measurementRefusesAProxyWithSeveralReplicasBeforeRestartingIt() throws Exception {
        installKubectlForMeasurement(null);

        Result result = runMeasurement("reports-a-latency", Map.of("PROXY_REPLICAS", "3"));

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("has 3 replicas"), result.output());
        assertFalse(Files.readString(callsLog).contains("rollout restart"), "the proxy must not be restarted: " + Files.readString(callsLog));
        assertFalse(MEASUREMENT_ROW.matcher(result.output()).find(), result.output());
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

        Result result = runMeasurement("reports-a-latency", Map.of(variable, value));

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(variable + " must be a positive whole number"), result.output());
        assertFalse(Files.exists(callsLog) && Files.readString(callsLog).contains("kubectl "), "no cluster call may be made: " + result.output());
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

        Result result = runMeasurement("reports-a-latency", Map.of("LARGE_BYTES", largeBytes));

        assertEquals(0, result.exitCode(), result.output());
        List<String> largeProduces = Files.readAllLines(workDirectory.resolve("producer-args.log")).stream()
                .filter(line -> line.contains("--record-size " + largeBytes + " ")).toList();
        assertEquals(2, largeProduces.size(), "the cold and the warm produce: " + largeProduces);
        for (String produce : largeProduces) {
            assertTrue(produce.contains("max.request.size=" + maxRequestSize), "room for the value and the record overhead: " + produce);
            assertTrue(produce.contains("buffer.memory=" + bufferMemory), "a buffer that holds at least two such requests: " + produce);
        }
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the tools pod fails          | exec -i deploy/kafka | stub: kubectl failed
            the proxy pods cannot be listed | get pods          | could not list the proxy pods
            the proxy log cannot be read    | logs              | could not read the log of
            """)
    void measurementFailsWhenKubectlFails(String scenario, String failingArgument, String expectedMessage) throws Exception {
        installKubectlForMeasurement(failingArgument);

        Result result = runMeasurement("reports-a-latency");

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(expectedMessage), result.output());
        if (failingArgument.startsWith("exec")) {
            assertFalse(MEASUREMENT_ROW.matcher(result.output()).find(), "a failed run must not print a measurement row: " + result.output());
        }
    }

    private static void assertFailedWith(Result result, String message) {
        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(message), result.output());
        assertFalse(result.output().contains(SUCCESS_LINE), result.output());
    }

    private Result runOverlapCheck(Path pluginDirectory) throws IOException, InterruptedException {
        return run(Map.of(), deployDirectory.resolve("docker/check-classpath-overlap.sh").toString(), "quay.io/example/proxy:0", pluginDirectory.toString());
    }

    private Result runUp(Path repository, Map<String, String> environment) throws IOException, InterruptedException {
        Map<String, String> withStubbedKubeconfig = new HashMap<>(environment);
        withStubbedKubeconfig.put("KUBECONFIG_FILE", kubeconfig().toString());
        return run(withStubbedKubeconfig, repository.resolve("deploy/kind/up.sh").toString());
    }

    private Result runSmokeTest() throws IOException, InterruptedException {
        return runSmokeTest(Map.of());
    }

    private Result runSmokeTest(Map<String, String> corruption) throws IOException, InterruptedException {
        Path kafkaBin = Files.createDirectories(workDirectory.resolve("smoke-kafka-bin"));
        writeExecutable(kafkaBin.resolve("kafka-topics.sh"), "exit 0\n");
        writeExecutable(kafkaBin.resolve("kafka-console-producer.sh"), "cat >/dev/null\n");
        writeExecutable(kafkaBin.resolve("kafka-console-consumer.sh"), """
                emit() {
                  if [ "$3" -eq 0 ]; then
                    head -c "$1" /dev/zero | tr '\\0' "$2"
                  else
                    head -c $(($3 - 1)) /dev/zero | tr '\\0' "$2"
                    printf '\\0'
                    head -c $(($1 - $3)) /dev/zero | tr '\\0' "$2"
                  fi
                  echo
                }
                case " $* " in
                  *" claim-check-proxy:9192 "*)
                    emit "${LENGTH_OF_RECORD_1:-1024}" b "${NUL_IN_RECORD_1:-0}"
                    emit 1025 c "${NUL_IN_RECORD_2:-0}"
                    emit 5000 a "${NUL_IN_RECORD_3:-0}" ;;
                  *)
                    emit 1024 b "${NUL_IN_BROKER_VALUE:-0}"
                    echo "KRC1 stand-in envelope one"
                    echo "KRC1 stand-in envelope two" ;;
                esac
                """);
        Map<String, String> environment = new HashMap<>(corruption);
        environment.put("KUBECONFIG_FILE", kubeconfig().toString());
        environment.put("KAFKA_BIN", kafkaBin.toString());
        environment.put("POD_TMP", Files.createDirectories(workDirectory.resolve("pod-tmp")).toString());
        return run(environment, deployDirectory.resolve("kind/smoke.sh").toString());
    }

    private Result runMeasurement(String producerBehaviour) throws IOException, InterruptedException {
        return runMeasurement(producerBehaviour, Map.of());
    }

    private Result runMeasurement(String producerBehaviour, Map<String, String> extraEnvironment) throws IOException, InterruptedException {
        Path kafkaBin = Files.createDirectories(workDirectory.resolve("kafka-bin"));
        writeExecutable(kafkaBin.resolve("kafka-topics.sh"), "exit 0\n");
        writeExecutable(kafkaBin.resolve("kafka-producer-perf-test.sh"), """
                echo "$*" >> "$POD_TMP/producer-args.log"
                inside_the_window="51 records sent, 50.0 records/sec (0.00 MB/sec), 3.10 ms avg latency, 7.00 ms max latency."
                outside_the_window="100 records sent, 50.0 records/sec (0.00 MB/sec), 3.20 ms avg latency, 9.00 ms max latency."
                case " $* " in
                  *" --num-records 1500 "*)
                    case "$PRODUCER_BEHAVIOUR" in
                      load-reports-nothing) ;;
                      load-reports-only-inside-the-window) echo "$inside_the_window" ;;
                      load-reports-only-outside-the-window) sleep 1.5; echo "$outside_the_window" ;;
                      load-fails-after-reporting)
                        echo "$inside_the_window"
                        echo "$outside_the_window"
                        echo "ERROR: lost the connection to the proxy" >&2
                        exit 1 ;;
                      *) echo "$inside_the_window"; sleep 1.5; echo "$outside_the_window" ;;
                    esac ;;
                  *)
                    case "$PRODUCER_BEHAVIOUR" in
                      exits-with-an-error) echo "ERROR: could not send the record" >&2; exit 1 ;;
                      reports-no-record) echo "Exception in the send callback" ;;
                      *) echo "1 records sent, 7.5 records/sec (0.04 MB/sec), 133.00 ms avg latency, 133.00 ms max latency, 133 ms 50th." ;;
                    esac ;;
                esac
                """);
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
        Map<String, String> environment = new HashMap<>(Map.of(
                "KUBECONFIG_FILE", kubeconfig().toString(),
                "RUNS", "1",
                "KAFKA_BIN", kafkaBin.toString(),
                "POD_TMP", Files.createDirectories(workDirectory).toString(),
                "PRODUCER_BEHAVIOUR", producerBehaviour));
        environment.putAll(extraEnvironment);
        return run(environment, deployDirectory.resolve("kind/measure-first-use.sh").toString());
    }

    private Path kubeconfig() {
        return workDirectory.resolve("kubeconfig/config");
    }

    private Result run(Map<String, String> environment, String script, String... arguments) throws IOException, InterruptedException {
        Path outputFile = Files.createTempFile(workDirectory, "output", ".txt");
        List<String> command = new ArrayList<>(List.of("sh", script));
        command.addAll(List.of(arguments));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(outputFile.toFile());
        builder.environment().put("CLUSTER_NAME", CLUSTER);
        builder.environment().putAll(environment);
        builder.environment().put("PATH", stubBin + File.pathSeparator + System.getenv("PATH"));
        builder.environment().put("CALLS_LOG", callsLog.toString());
        Process process = builder.start();
        if (!process.waitFor(60, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("the script did not finish within 60 seconds: " + Files.readString(outputFile));
        }
        return new Result(process.exitValue(), Files.readString(outputFile));
    }

    private Path jarDirectory(String name, String jarName, String... entries) throws IOException {
        Path directory = Files.createDirectories(workDirectory.resolve(name));
        writeJar(directory.resolve(jarName), entries);
        return directory;
    }

    private static void writeJar(Path jar, String... entries) throws IOException {
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(jar))) {
            for (String entry : entries) {
                out.putNextEntry(new ZipEntry(entry));
                out.write(1);
                out.closeEntry();
            }
        }
    }

    private void installDockerThatSuppliesProxyLibraries(Path proxyLibraries) throws IOException {
        installStub("docker", """
                case "$1" in
                  create) echo stub-container ;;
                  cp) mkdir -p "$3" && cp -R "%s/." "$3" ;;
                  rm) ;;
                  *) echo "unexpected docker $*" >&2; exit 2 ;;
                esac
                """.formatted(proxyLibraries));
    }

    private Path copyOfTheDeployDirectoryWithStubbedImageBuild() throws IOException {
        Path repository = Files.createDirectories(workDirectory.resolve("repository"));
        Path kind = Files.createDirectories(repository.resolve("deploy/kind"));
        try (var manifests = Files.list(deployDirectory.resolve("kind"))) {
            for (Path source : manifests.toList()) {
                Files.copy(source, kind.resolve(source.getFileName()));
            }
        }
        Path docker = Files.createDirectories(repository.resolve("deploy/docker"));
        writeExecutable(docker.resolve("build-image.sh"), "echo \"build-image $*\" >> \"$CALLS_LOG\"\n");
        return repository;
    }

    private void installStubsForUp() throws IOException {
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
    }

    private void installKubectlForSmokeTest(String failingArgument) throws IOException {
        String failure = failingArgument == null ? "" : "*" + failingArgument + "*) echo \"stub: kubectl exec failed\" >&2; exit 1 ;;";
        installStub("kubectl", """
                echo "kubectl $*" >> "$CALLS_LOG"
                all="$*"
                case "$all" in
                  FAILURE
                  *"exec -i deploy/kafka"*)
                    while [ "$1" != "--" ]; do shift; done
                    shift
                    sed -e "s#/tmp/#$POD_TMP/#g" -e "s#/opt/kafka/bin#$KAFKA_BIN#" | "$@" ;;
                  *awslocal*)
                    rest=${all#*claim-checks/}
                    topic=${rest%%/*}
                    echo "2026-12-22 10:00:00       1025 claim-checks/$topic/aaa"
                    echo "2026-12-22 10:00:00       5000 claim-checks/$topic/bbb" ;;
                  *"env TOPIC="*)
                    topic=${all#*TOPIC=}
                    topic=${topic%% *}
                    echo "1025 claim-checks/$topic/aaa"
                    echo "5000 claim-checks/$topic/bbb" ;;
                esac
                """.replace("FAILURE", failure));
    }

    private void installKubectlForMeasurement(String failingArgument) throws IOException {
        String failure = failingArgument == null ? "" : "*\"" + failingArgument + "\"*) echo \"stub: kubectl failed\" >&2; exit 1 ;;";
        installStub("kubectl", """
                echo "kubectl $*" >> "$CALLS_LOG"
                all="$*"
                case "$all" in
                  FAILURE
                  *"exec -i deploy/kafka"*)
                    while [ "$1" != "--" ]; do shift; done
                    shift
                    sed -e "s#/tmp/#$POD_TMP/#g" -e "s#/opt/kafka/bin#$KAFKA_BIN#" | "$@" ;;
                  *"spec.replicas"*) echo "${PROXY_REPLICAS:-1}" ;;
                  *"get deployment"*) echo 1 ;;
                  *"get pods"*) echo pod/claim-check-proxy-abc ;;
                  *" logs "*) echo "2026-12-22T10:00:00Z Created AWS clients for region=eu-west-1" ;;
                esac
                """.replace("FAILURE", failure));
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
            Matcher matcher = PROXY_IMAGE_IN_MANIFEST.matcher(Files.readString(repository.resolve("deploy/kind/claim-check-proxy.yaml")));
            assertTrue(matcher.find(), "the proxy manifest must name a claim-check-proxy image");
            return matcher.group(1);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private record Result(int exitCode, String output) {
    }
}
