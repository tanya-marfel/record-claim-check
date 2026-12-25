/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.time.Duration;

import org.junit.jupiter.api.BeforeAll;

/**
 * What every end-to-end scenario shares: the one connection to the kind cluster, and the time a read
 * through the proxy may take. A concrete scenario class still carries {@link KindE2e}, which keeps it out
 * of {@code ./gradlew check}.
 */
abstract class KindClusterTest {

    static final Duration READ_TIMEOUT = Duration.ofSeconds(60);

    static KindEnvironment cluster;

    @BeforeAll
    static void connectToTheCluster() throws Exception {
        cluster = KindEnvironment.shared();
    }
}
