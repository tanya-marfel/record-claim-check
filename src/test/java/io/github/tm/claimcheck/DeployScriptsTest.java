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

    @Test
    void overlapCheckPassesWhenNoClassIsSuppliedByTwoJars() throws Exception {
        Path plugin = jarDirectory("plugin", "claim-check.jar", "io/github/tm/ClaimCheck.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory("proxy", "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));

        Result result = runOverlapCheck(plugin);

        assertEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains(SUCCESS_LINE), result.output());
    }

    @Test
    void overlapCheckFailsWhenTheSameClassIsInDifferentJars() throws Exception {
        Path plugin = jarDirectory("plugin", "commons-codec-1.17.1.jar", "org/apache/commons/codec/Hex.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory("proxy", "commons-codec-1.19.0.jar", "org/apache/commons/codec/Hex.class"));

        Result result = runOverlapCheck(plugin);

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("shadows or is shadowed by"), result.output());
        assertFalse(result.output().contains(SUCCESS_LINE), result.output());
    }

    @Test
    void overlapCheckIgnoresAJarThatHasTheSameNameInBothPlaces() throws Exception {
        Path plugin = jarDirectory("plugin", "kroxylicious-kafka-message-tools-0.25.0.jar", "io/kroxylicious/Tools.class");
        installDockerThatSuppliesProxyLibraries(jarDirectory("proxy", "kroxylicious-kafka-message-tools-0.25.0.jar", "io/kroxylicious/Tools.class"));

        Result result = runOverlapCheck(plugin);

        assertEquals(0, result.exitCode(), result.output());
    }

    @Test
    void overlapCheckFailsWhenAPluginJarCannotBeListed() throws Exception {
        Path plugin = jarDirectory("plugin", "claim-check.jar", "io/github/tm/ClaimCheck.class");
        Files.writeString(plugin.resolve("corrupt.jar"), "this is not a zip archive");
        installDockerThatSuppliesProxyLibraries(jarDirectory("proxy", "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));

        Result result = runOverlapCheck(plugin);

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("Cannot list the entries of"), result.output());
        assertFalse(result.output().contains(SUCCESS_LINE), result.output());
    }

    @Test
    void overlapCheckFailsWhenAProxyJarCannotBeListed() throws Exception {
        Path plugin = jarDirectory("plugin", "claim-check.jar", "io/github/tm/ClaimCheck.class");
        Path proxy = jarDirectory("proxy", "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class");
        Files.writeString(proxy.resolve("corrupt.jar"), "this is not a zip archive");
        installDockerThatSuppliesProxyLibraries(proxy);

        Result result = runOverlapCheck(plugin);

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("Cannot list the entries of"), result.output());
        assertFalse(result.output().contains(SUCCESS_LINE), result.output());
    }

    @Test
    void overlapCheckFailsWhenThePluginDirectoryDoesNotExist() throws Exception {
        installDockerThatSuppliesProxyLibraries(jarDirectory("proxy", "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));

        Result result = runOverlapCheck(workDirectory.resolve("missing-plugin"));

        assertNotEquals(0, result.exitCode(), result.output());
        assertTrue(result.output().contains("No JAR found"), result.output());
        assertFalse(result.output().contains(SUCCESS_LINE), result.output());
    }

    @Test
    void overlapCheckFailsWhenThePluginDirectoryHoldsNoJar() throws Exception {
        installDockerThatSuppliesProxyLibraries(jarDirectory("proxy", "kroxylicious-runtime.jar", "io/kroxylicious/Proxy.class"));

        Result result = runOverlapCheck(Files.createDirectories(workDirectory.resolve("empty-plugin")));

        assertNotEquals(0, result.exitCode(), result.output());
        assertFalse(result.output().contains(SUCCESS_LINE), result.output());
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
        assertTrue(calls.contains("kind load docker-image " + proxyImage + " --name claim-check"), calls.toString());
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

    private Result runOverlapCheck(Path pluginDirectory) throws IOException, InterruptedException {
        return run(Map.of(), deployDirectory.resolve("docker/check-classpath-overlap.sh").toString(), "quay.io/example/proxy:0", pluginDirectory.toString());
    }

    private Result runUp(Path repository, Map<String, String> environment) throws IOException, InterruptedException {
        Map<String, String> withStubbedKubeconfig = new HashMap<>(environment);
        withStubbedKubeconfig.put("KUBECONFIG_FILE", workDirectory.resolve("kubeconfig/config").toString());
        return run(withStubbedKubeconfig, repository.resolve("deploy/kind/up.sh").toString());
    }

    private Result run(Map<String, String> environment, String script, String... arguments) throws IOException, InterruptedException {
        Path outputFile = Files.createTempFile(workDirectory, "output", ".txt");
        List<String> command = new ArrayList<>(List.of("sh", script));
        command.addAll(List.of(arguments));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(outputFile.toFile());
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
