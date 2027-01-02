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
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs a script of {@code deploy/loadtest} with stand-ins for the programs it calls. */
final class ShellScripts {

    private ShellScripts() {
    }

    static void standIn(Path directory, String program, String body) throws IOException {
        var file = Files.createDirectories(directory).resolve(program);
        Files.writeString(file, "#!/bin/sh\n" + body, UTF_8);
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rwxr-xr-x"));
    }

    static Run run(String script, Path standIns, Map<String, String> environment, List<String> arguments)
            throws IOException, InterruptedException {
        return start(script, standIns, environment, arguments).await();
    }

    static Running start(String script, Path standIns, Map<String, String> environment, List<String> arguments)
            throws IOException {
        var command = new ArrayList<>(List.of("sh",
                Path.of(System.getProperty("claimcheck.deployDirectory"), "loadtest", script).toString()));
        command.addAll(arguments);
        var output = Files.createTempFile(standIns.getParent(), "output", ".txt");
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile());
        builder.environment().clear();
        builder.environment().put("PATH", standIns + ":/usr/bin:/bin");
        builder.environment().putAll(environment);
        return new Running(builder.start(), output);
    }

    private static void awaitExit(Process process) throws InterruptedException {
        var finished = process.waitFor(60, TimeUnit.SECONDS);
        if (!finished) {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            process.destroyForcibly();
        }
        assertTrue(finished, "the script did not finish");
    }

    record Running(Process process, Path output) {

        Run await() throws IOException, InterruptedException {
            awaitExit(process);
            return new Run(process.exitValue(), Files.readString(output, UTF_8));
        }
    }

    record Run(int exitCode, String output) {

        void assertSucceeded() {
            assertEquals(0, exitCode, output);
        }

        void assertFailedWith(String message) {
            assertNotEquals(0, exitCode, output);
            assertPrinted(message);
        }

        void assertPrinted(String text) {
            assertTrue(output.contains(text), output);
        }
    }
}
