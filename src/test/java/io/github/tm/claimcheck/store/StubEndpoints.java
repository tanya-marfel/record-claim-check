/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;

/**
 * Endpoints of the loopback servers that stand in for S3 in the store tests. Building the URI
 * from its parts brackets an IPv6 loopback host, which string concatenation does not.
 */
final class StubEndpoints {

    private static final String HTTP = "http";

    private StubEndpoints() {
    }

    static URI httpUri(InetSocketAddress stubAddress) {
        try {
            return new URI(HTTP, null, stubAddress.getAddress().getHostAddress(), stubAddress.getPort(),
                    null, null, null);
        } catch (URISyntaxException malformedHost) {
            throw new IllegalArgumentException("Stub address is not a valid URI host: " + stubAddress,
                    malformedHost);
        }
    }
}
