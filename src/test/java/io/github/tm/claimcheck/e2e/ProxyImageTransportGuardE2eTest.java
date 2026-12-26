/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static io.github.tm.claimcheck.e2e.ProxyImageEnvironment.LOCALSTACK_ENDPOINT_HOST;
import static io.github.tm.claimcheck.e2e.ProxyImageEnvironment.THRESHOLD_BYTES;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Shows that the AWS SDK in the packaged proxy image loads
 * {@code ProxyIdentityTransportGuard} from the plugin classpath. The unit tests cannot: they run with
 * the guard on the test classpath, whatever the image holds.
 *
 * <p>The guard matters only while the default credential chain calls STS through a client of its
 * own, so the proxy gets its identity from a web identity token.
 */
@ProxyImage
class ProxyImageTransportGuardE2eTest {

    private static final String SHARED_CONFIG_WITHOUT_ENDPOINT = """
            [default]
            region = us-east-1
            """;
    private static final String SHARED_CONFIG_WITH_PLAINTEXT_ENDPOINT =
            SHARED_CONFIG_WITHOUT_ENDPOINT + "endpoint_url = http://" + LOCALSTACK_ENDPOINT_HOST + "\n";

    private static final String REFUSAL = "The AWS SDK must use https to obtain the proxy identity";

    private static ProxyImageEnvironment environment;

    @BeforeAll
    static void startKafkaAndLocalStack() {
        environment = new ProxyImageEnvironment();
    }

    @AfterAll
    static void stopKafkaAndLocalStack() {
        if (environment != null) {
            environment.close();
        }
    }

    @Test
    void withPlaintextAllowedValuesOnBothSidesOfTheThresholdAreConsumedUnchanged() {
        var topic = "orders.image.allowed";
        var inline = "b".repeat(THRESHOLD_BYTES);
        var offloaded = "a".repeat(THRESHOLD_BYTES + 1);
        var objectStoreConfig = """
                endpointOverride: http://%s
                pathStyleAccess: true
                allowPlaintextEndpoint: true
                """.formatted(LOCALSTACK_ENDPOINT_HOST);
        environment.createTopic(topic);
        var assumptionsBefore = environment.roleAssumptionsReceivedByLocalStack();

        try (var proxy = environment.startProxy(objectStoreConfig, SHARED_CONFIG_WITH_PLAINTEXT_ENDPOINT)) {
            var produced = environment.produceThroughTheProxy(topic, List.of(inline, offloaded));

            assertEquals(0, produced.getExitCode(), () -> "the producer failed: " + produced.getStderr() + proxy.log());
            assertEquals(inline + "\n" + offloaded + "\n", environment.consumeThroughTheProxy(topic, 2),
                    "the proxy must return both values as they were produced");
            var onTheBroker = environment.consumeFromTheBroker(topic, 2);
            assertTrue(onTheBroker.contains(inline), "a value at the threshold must stay in the record");
            assertTrue(onTheBroker.contains("KRC1") && !onTheBroker.contains(offloaded),
                    "a value above the threshold must reach the broker as an envelope");
            assertNotEquals(assumptionsBefore, environment.roleAssumptionsReceivedByLocalStack(),
                    "the proxy identity must come through STS, or the other scenario proves nothing");
        }
    }

    @Test
    void aPlaintextEndpointGainedAfterStartupSendsNoStsRequestAndFailsTheProduce() {
        var topic = "orders.image.refused";
        var objectStoreConfig = """
                endpointOverride: https://%s
                pathStyleAccess: true
                """.formatted(LOCALSTACK_ENDPOINT_HOST);
        environment.createTopic(topic);

        try (var proxy = environment.startProxy(objectStoreConfig, SHARED_CONFIG_WITHOUT_ENDPOINT)) {
            proxy.replaceSharedAwsConfig(SHARED_CONFIG_WITH_PLAINTEXT_ENDPOINT);
            var assumptionsBefore = environment.roleAssumptionsReceivedByLocalStack();

            var produced = environment.produceThroughTheProxy(topic, List.of("a".repeat(THRESHOLD_BYTES + 1)));

            var log = proxy.logAwaiting("ERROR", REFUSAL);
            assertAll(
                    () -> assertNotEquals(0, produced.getExitCode(), "the producer must fail"),
                    () -> assertEquals(assumptionsBefore, environment.roleAssumptionsReceivedByLocalStack(),
                            "no STS request may arrive over the plaintext endpoint: is the guard in the image?"),
                    () -> assertEquals(0, environment.recordCountOnTheBroker(topic),
                            "no record may reach the broker"),
                    () -> assertTrue(log.lines().anyMatch(line -> line.contains("ERROR") && line.contains(REFUSAL)),
                            "the refusal must be logged at ERROR: is the guard in the image?"),
                    () -> assertFalse(log.contains(LOCALSTACK_ENDPOINT_HOST), "the log must not repeat the endpoint"));
        }
    }
}
