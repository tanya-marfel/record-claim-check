/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs {@code deploy/loadtest/loadtest.sh} against a stand-in for {@code docker}. */
@DisabledOnOs(OS.WINDOWS)
class LoadTestScriptTest {

    private static final String SETTINGS = """
            BUCKET_NAME=example-claim-checks-loadtest
            BUCKET_REGION=eu-west-1
            ROLE_ARN=arn:aws:iam::111122223333:role/claim-check/loadtest
            EXTERNAL_ID=example-external-id-change-me
            SKIP_BUILD=true
            """;

    @TempDir
    Path directory;

    private Path results;
    private Path calls;

    @BeforeEach
    void installDocker() throws IOException {
        results = directory.resolve("results");
        calls = directory.resolve("docker-calls.log");
        Files.createFile(Files.createDirectories(directory.resolve("lib")).resolve("load-generator.jar"));
        dockerThatFailsOn("nothing-fails");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            BUCKET_NAME=                              | BUCKET_NAME is not set
            BUCKET_NAME='bucket" injected: true'      | BUCKET_NAME has a character that is not allowed
            ROLE_ARN='arn: {}'                        | ROLE_ARN has a character that is not allowed
            EXTERNAL_ID='two words'                   | EXTERNAL_ID has a character that is not allowed
            STORE=gcs                                 | STORE must be aws or localstack
            THRESHOLD_BYTES=0                         | THRESHOLD_BYTES must be a positive whole number
            S3_DELAY_MILLIS=-1                        | S3_DELAY_MILLIS has a character that is not allowed
            S3_DELAY_MILLIS=1.5                       | S3_DELAY_MILLIS has a character that is not allowed
            S3_DELAY_MILLIS=60001                     | S3_DELAY_MILLIS must be at most 60000
            S3_DELAY_MILLIS=500                       | S3_DELAY_MILLIS needs STORE=localstack
            """)
    void anInvalidSettingIsRefusedBeforeAnyContainer(String override, String message) throws Exception {
        var run = loadTest(SETTINGS + override + "\n", "batch");

        run.assertFailedWith(message);
        assertFalse(Files.exists(calls), "docker was called");
    }

    @Test
    void theAwsStoreKeepsTheEndpointsOfAws() throws Exception {
        loadTest(SETTINGS, "batch").assertSucceeded();

        assertFalse(generated("proxy-config.yaml").contains("endpointOverride"));
        assertFalse(dockerCalls().contains("compose.localstack.yaml"));
        assertTrue(generated("mappings.yaml").contains("    externalId: \"example-external-id-change-me\"\n"));
    }

    @Test
    void theLocalStackStoreAddsItsEndpointAndItsComposeFile() throws Exception {
        loadTest(SETTINGS + "STORE=localstack\n", "batch").assertSucceeded();

        assertTrue(generated("proxy-config.yaml").contains("endpointOverride: http://localstack:4566"));
        assertTrue(dockerCalls().contains("compose.localstack.yaml"));
    }

    @Test
    void aRehearsalAddsNoDelayUnlessOneIsSet() throws Exception {
        loadTest(SETTINGS + "STORE=localstack\n", "batch").assertSucceeded();

        assertFalse(dockerCalls().contains("store-delay"), dockerCalls());
        assertTrue(summary().contains("- artificial S3 delay: none\n"), summary());
    }

    @Test
    void aDelayedRehearsalGoesThroughTheRelayAndSaysSo() throws Exception {
        loadTest(SETTINGS + "STORE=localstack\nS3_DELAY_MILLIS=500\n", "batch").assertSucceeded();

        assertTrue(generated("proxy-config.yaml").contains("endpointOverride: http://store-delay:4566"));
        assertTrue(dockerCalls().contains("up --detach --wait --force-recreate --no-deps store-delay"), dockerCalls());
        assertTrue(summary().contains("artificial S3 delay: 500 ms added to each request"), summary());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            nothing-fails | 2027-01-01T00:00:10Z
            date -u       | 2027-01-01T00:00:07Z
            """)
    void aStepReportsItsHeapOverTheLifeOfTheProxy(String failingCall, String measuredUntil) throws Exception {
        dockerThatFailsOn(failingCall);

        loadTest(SETTINGS, "batch").assertSucceeded();

        assertTrue(dockerCalls().contains("logs --since 2027-01-01T00:00:00Z"), dockerCalls());
        assertTrue(dockerCalls().contains("2027-01-01T00:00:00Z " + measuredUntil), dockerCalls());
    }

    @Test
    void aStepThatFailsStillReportsTheHeapAndIsNotDone() throws Exception {
        dockerThatFailsOn("loadgen batch");

        var run = loadTest(SETTINGS, "batch");

        run.assertFailedWith("step batch did not finish");
        assertTrue(dockerCalls().contains("loadgen heap-report batch"), dockerCalls());
        assertFalse(run.output().contains("DONE"), run.output());
    }

    private void dockerThatFailsOn(String argument) throws IOException {
        var docker = Files.createDirectories(directory.resolve("bin")).resolve("docker");
        Files.writeString(docker, """
                #!/bin/sh
                echo "$*" >> '%s'
                case "$*" in *'%s'*) exit 1 ;; esac
                case "$1 $*" in
                    inspect*StartedAt*) echo 2027-01-01T00:00:00Z ;;
                    inspect*FinishedAt*) echo 2027-01-01T00:00:07Z ;;
                    exec*'date -u'*) echo 2027-01-01T00:00:10Z ;;
                esac
                """.formatted(calls, argument), UTF_8);
        Files.setPosixFilePermissions(docker, PosixFilePermissions.fromString("rwxr-xr-x"));
    }

    private ScriptRun loadTest(String settings, String command) throws IOException, InterruptedException {
        var envFile = Files.writeString(directory.resolve("test.env"), settings, UTF_8);
        var script = Path.of(System.getProperty("claimcheck.deployDirectory"), "loadtest", "loadtest.sh");
        var output = directory.resolve("output.txt");
        var builder = new ProcessBuilder(new ArrayList<>(List.of("sh", script.toString(), envFile.toString(), command)))
                .redirectErrorStream(true)
                .redirectOutput(output.toFile());
        builder.environment().clear();
        builder.environment().put("PATH", directory.resolve("bin") + ":/usr/bin:/bin");
        builder.environment().put("RESULTS_ROOT", results.toString());
        builder.environment().put("RUN_ID", "test");
        builder.environment().put("JAR_DIR", directory.resolve("lib").toString());
        var process = builder.start();
        assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the script did not finish");
        return new ScriptRun(process.exitValue(), Files.readString(output, UTF_8));
    }

    private String generated(String file) throws IOException {
        return Files.readString(results.resolve("test/config").resolve(file), UTF_8);
    }

    private String summary() throws IOException {
        return Files.readString(results.resolve("test/summary.md"), UTF_8);
    }

    private String dockerCalls() throws IOException {
        return Files.readString(calls, UTF_8);
    }

    private record ScriptRun(int exitCode, String output) {

        void assertSucceeded() {
            assertEquals(0, exitCode, output);
        }

        void assertFailedWith(String message) {
            assertNotEquals(0, exitCode, output);
            assertTrue(output.contains(message), output);
        }
    }
}
