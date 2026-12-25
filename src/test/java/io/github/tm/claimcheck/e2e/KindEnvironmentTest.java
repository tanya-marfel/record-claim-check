/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs {@link KindEnvironment} against a stand-in {@code kubectl}, because a leaked port-forward or a
 * skipped wait is found only by someone who runs the end-to-end tests against a cluster, and
 * {@code ./gradlew check} must not need one.
 */
@DisabledOnOs(value = OS.WINDOWS, disabledReason = "the stand-in kubectl is a POSIX shell script")
class KindEnvironmentTest {

    private static final List<String> PROPERTIES = List.of("claimcheck.e2e.kubeconfig", "claimcheck.e2e.context", "claimcheck.e2e.kubectl");

    @TempDir
    Path workDirectory;

    private Path forwardPids;
    private Path kubectlCalls;

    @BeforeEach
    void pointTheEnvironmentAtAStandInKubectl() throws IOException {
        forwardPids = workDirectory.resolve("forward-pids.txt");
        Files.writeString(forwardPids, "");
        kubectlCalls = workDirectory.resolve("kubectl-calls.txt");
        Files.writeString(kubectlCalls, "");
        Path kubeconfig = Files.writeString(workDirectory.resolve("kubeconfig"), "");
        System.setProperty("claimcheck.e2e.kubeconfig", kubeconfig.toString());
        System.setProperty("claimcheck.e2e.context", "kind-unit-test");
    }

    @AfterEach
    void stopAnythingTheStandInLeftRunning() throws IOException {
        PROPERTIES.forEach(System::clearProperty);
        for (long pid : startedForwards()) {
            ProcessHandle.of(pid).ifPresent(ProcessHandle::destroyForcibly);
        }
    }

    @Test
    void initializationForwardsTheProxyAndTheBroker() throws Exception {
        installKubectl("", "", 0);

        KindEnvironment environment = KindEnvironment.connect();

        assertEquals(2, startedForwards().size(), "one forward for the proxy and one for the broker");
        environment.stopForwarding();
        awaitNoForwardRunning();
    }

    @Test
    void aFailedInitializationLeavesNoPortForwardRunning() throws Exception {
        installKubectl("echo \"unable to listen on port 9092\" >&2; exit 1", "", 0);

        assertThrows(IllegalStateException.class, KindEnvironment::connect);

        assertEquals(1, startedForwards().size(), "the proxy forward started before the broker forward failed");
        awaitNoForwardRunning();
    }

    @Test
    void scalingLocalstackDownFailsWhenTheWaitDoesNotConfirmThatItsPodsAreGone() throws Exception {
        installKubectl("", "error: timed out waiting for the condition on pods/localstack-abc", 1);

        withAConnectedEnvironment(environment -> {
            AssertionError failure = assertThrows(AssertionError.class, () -> environment.scaleLocalstack(0));
            assertTrue(failure.getMessage().contains("timed out waiting for the condition"), failure.getMessage());
        });
    }

    @Test
    void scalingLocalstackDownReturnsOnceTheWaitConfirmsThatItsPodsAreGone() throws Exception {
        installKubectl("", "", 0);

        withAConnectedEnvironment(environment -> assertDoesNotThrow(() -> environment.scaleLocalstack(0)));
    }

    @Test
    void whileLocalstackIsStoppedRunsTheScenarioAfterScalingItDownAndScalesItBackUpAfterwards() throws Exception {
        installKubectl("", "", 0);
        List<String> scalesWhileTheScenarioRuns = new ArrayList<>();

        withAConnectedEnvironment(environment -> environment.whileLocalstackIsStopped(() -> scalesWhileTheScenarioRuns.addAll(localstackScales())));

        assertEquals(List.of("scale deployment/localstack --replicas=0"), scalesWhileTheScenarioRuns);
        assertEquals(List.of("scale deployment/localstack --replicas=0", "scale deployment/localstack --replicas=1"), localstackScales());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            the scenario fails                         | 0
            the wait for its pods to go away times out | 1
            """)
    void whileLocalstackIsStoppedScalesItBackUpWhenSomethingFails(String failure, int waitExitCode) throws Exception {
        installKubectl("", "error: timed out waiting for the condition on pods/localstack-abc", waitExitCode);

        withAConnectedEnvironment(environment -> assertThrows(AssertionError.class, () -> environment.whileLocalstackIsStopped(() -> {
            throw new AssertionError("the scenario failed");
        })));

        assertEquals(List.of("scale deployment/localstack --replicas=0", "scale deployment/localstack --replicas=1"), localstackScales());
    }

    private void installKubectl(String brokerForward, String waitMessage, int waitExitCode) throws IOException {
        Path kubectl = workDirectory.resolve("kubectl");
        Files.writeString(kubectl, """
                #!/bin/sh
                shift 6
                echo "$*" >> "KUBECTL_CALLS"
                case "$1 $2" in
                  "get deployments") echo deployment.apps/claim-check-proxy ;;
                  BROKER_FORWARD
                  "port-forward service/"*)
                    echo $$ >> "FORWARD_PIDS"
                    shift 2
                    for mapping in "$@"; do echo "Forwarding from 127.0.0.1:${mapping%%:*} -> ${mapping##*:}"; done
                    exec sleep 300 ;;
                  "wait --for=delete") echo "WAIT_MESSAGE" >&2; exit WAIT_EXIT ;;
                esac
                """
                .replace("BROKER_FORWARD", brokerForward.isEmpty() ? "" : "\"port-forward service/kafka\") " + brokerForward + " ;;")
                .replace("FORWARD_PIDS", forwardPids.toString())
                .replace("KUBECTL_CALLS", kubectlCalls.toString())
                .replace("WAIT_MESSAGE", waitMessage)
                .replace("WAIT_EXIT", Integer.toString(waitExitCode)), UTF_8);
        Files.setPosixFilePermissions(kubectl, PosixFilePermissions.fromString("rwxr-xr-x"));
        System.setProperty("claimcheck.e2e.kubectl", kubectl.toString());
    }

    private void withAConnectedEnvironment(EnvironmentAction action) throws Exception {
        KindEnvironment environment = KindEnvironment.connect();
        try {
            action.accept(environment);
        }
        finally {
            environment.stopForwarding();
        }
    }

    private List<String> localstackScales() throws IOException {
        return Files.readAllLines(kubectlCalls).stream().filter(call -> call.startsWith("scale deployment/localstack")).toList();
    }

    private List<Long> startedForwards() throws IOException {
        return Files.readAllLines(forwardPids).stream().filter(line -> !line.isBlank()).map(Long::parseLong).toList();
    }

    private void awaitNoForwardRunning() {
        Awaitility.await("every port forward the stand-in started to stop")
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> assertTrue(startedForwards().stream().noneMatch(pid -> ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false)),
                        "a port forward is still running"));
    }

    @FunctionalInterface
    private interface EnvironmentAction {

        void accept(KindEnvironment environment) throws Exception;
    }
}
