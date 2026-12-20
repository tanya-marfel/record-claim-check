/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.Callable;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static io.github.tm.claimcheck.e2e.KindEnvironment.BROKER_BOOTSTRAP;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Edits the mounted mappings ConfigMap while the proxy runs. Kubernetes projects a changed ConfigMap into
 * the pod after a delay of up to about a minute, and {@code FileMappingSource} then notices the new file
 * within its five-second poll, so these scenarios wait minutes, not seconds.
 */
@KindE2e
class MappingReloadKindE2eTest {

    private static final String RELOAD_FAILURE_LOG = "Failed to reload storage mappings; keeping previous snapshot";
    private static final Duration PROJECTION_TIMEOUT = Duration.ofMinutes(5);
    private static final int PROBE_SIZE = 2000;
    private static final int PROBE_SIZE_ABOVE_THE_RAISED_THRESHOLD = 5000;

    private static KindEnvironment cluster;

    @BeforeAll
    static void connectToTheCluster() throws Exception {
        cluster = KindEnvironment.shared();
    }

    @Test
    void aChangedMappingFileTakesEffectWithoutARestartAndAnInvalidOneKeepsTheLastGoodMappings() throws Exception {
        String original = cluster.mappingsYaml();
        String raised = original.replace("thresholdBytes: " + KindEnvironment.THRESHOLD_BYTES, "thresholdBytes: 4096");
        assertNotEquals(original, raised, "the deployed mappings no longer name the threshold this scenario changes");
        String podBefore = cluster.proxyPodIdentity();
        assertTrue(isOffloaded(PROBE_SIZE), "a value above the deployed threshold must start out offloaded");

        try {
            cluster.replaceMappings(raised);
            awaitThat("a value below the raised threshold stays in the record", () -> !isOffloaded(PROBE_SIZE));
            assertTrue(isOffloaded(PROBE_SIZE_ABOVE_THE_RAISED_THRESHOLD), "a value above the raised threshold is still offloaded");

            int failuresBefore = countReloadFailuresInProxyLog();
            cluster.replaceMappings("mappings: [this is: not valid\n");
            awaitThat("the proxy reports the reload it could not apply", () -> countReloadFailuresInProxyLog() > failuresBefore);
            assertFalse(isOffloaded(PROBE_SIZE), "a failed reload must keep the last good mappings, not fall back or stop offloading");
            assertTrue(isOffloaded(PROBE_SIZE_ABOVE_THE_RAISED_THRESHOLD));
        }
        finally {
            cluster.replaceMappings(original);
            awaitThat("the deployed threshold applies again", () -> isOffloaded(PROBE_SIZE));
        }

        assertEquals(podBefore, cluster.proxyPodIdentity(), "reloading must not restart the proxy");
    }

    private static void awaitThat(String description, Callable<Boolean> condition) {
        Awaitility.await(description)
                .atMost(PROJECTION_TIMEOUT)
                .pollInterval(Duration.ofSeconds(5))
                .until(condition);
    }

    private static boolean isOffloaded(int valueSize) throws Exception {
        String topic = E2eKafka.newTopic("reload");
        E2eKafka.send(topic, "k".getBytes(UTF_8), E2eKafka.payload(valueSize));
        byte[] onTheBroker = E2eKafka.read(BROKER_BOOTSTRAP, topic, 1, Duration.ofSeconds(60)).get(0).value();
        return onTheBroker.length < valueSize;
    }

    private static int countReloadFailuresInProxyLog() throws Exception {
        return (int) Arrays.stream(cluster.proxyLogs().split("\n")).filter(line -> line.contains(RELOAD_FAILURE_LOG)).count();
    }
}
