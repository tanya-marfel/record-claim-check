/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.InetSocketAddress;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Starts from literal loopback addresses, so the IPv6 case is covered even when the JVM running
 * the tests prefers IPv4.
 */
class StubEndpointsTest {

    private static final int STUB_PORT = 4566;

    @ParameterizedTest
    @CsvSource({
            "127.0.0.1, http://127.0.0.1:4566",
            "::1,       http://[0:0:0:0:0:0:0:1]:4566"
    })
    void eitherLoopbackFamilyBecomesAValidEndpoint(String loopbackAddress, String expectedEndpoint) {
        var endpoint = StubEndpoints.httpUri(stubListeningOn(loopbackAddress));

        assertEquals(expectedEndpoint, endpoint.toString());
    }

    private static InetSocketAddress stubListeningOn(String loopbackAddress) {
        return new InetSocketAddress(loopbackAddress, STUB_PORT);
    }
}
