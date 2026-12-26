/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.net.URI;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3ObjectStoreConfigTest {

    private static final String SECRET_MARKER = "should-not-appear";

    @Test
    void aMalformedEndpointIsNeverRepeatedAnywhereInTheFailure() {
        var endpoint = "https://minio.example:9000/ bucket?token=" + SECRET_MARKER;

        var failure = assertThrows(IllegalArgumentException.class,
                () -> new S3ObjectStoreConfig(endpoint, true, true));

        for (var current = (Throwable) failure; current != null; current = current.getCause()) {
            assertFalse(String.valueOf(current.getMessage()).contains(SECRET_MARKER),
                    "no exception in the chain may repeat the endpoint");
            assertFalse(String.valueOf(current.getMessage()).contains("minio.example"));
        }
        assertNull(failure.getCause(),
                "URISyntaxException quotes the input it could not parse, so attaching it as the cause "
                        + "would print the endpoint, and any credential in it, into the startup log");
    }

    @Test
    void defaultsResolveRegionalEndpointsOverTls() {
        var config = S3ObjectStoreConfig.defaults();

        assertNull(config.endpointOverride());
        assertNull(config.endpointUri());
        assertFalse(config.pathStyleAccess());
        assertFalse(config.allowPlaintextEndpoint());
        assertFalse(config.usesPlaintextEndpoint());
    }

    @Test
    void absentFlagsDefaultToFalse() {
        var config = new S3ObjectStoreConfig(null, null, null);

        assertFalse(config.pathStyleAccess());
        assertFalse(config.allowPlaintextEndpoint());
    }

    @Test
    void acceptsHttpsEndpointWithoutFlaggingPlaintext() {
        var config = new S3ObjectStoreConfig("https://s3.example.com:9000", true, false);

        assertEquals("https://s3.example.com:9000", config.endpointOverride());
        assertEquals("s3.example.com", config.endpointUri().getHost());
        assertTrue(config.pathStyleAccess());
        assertFalse(config.usesPlaintextEndpoint());
    }

    @Test
    void acceptsAnExplicitlyAllowedPlaintextEndpointAndReportsIt() {
        var config = new S3ObjectStoreConfig("http://localhost:4566", true, true);

        assertTrue(config.usesPlaintextEndpoint());
    }

    @ParameterizedTest
    @CsvSource(nullValues = "unset", value = {
            "http://localhost:4566, unset",
            "http://localhost:4566, false",
            "HTTP://localhost:4566, unset",
            "http://127.0.0.1:4566, unset",
            "http://s3.example.com, false"
    })
    void rejectsAPlaintextEndpointThatIsNotExplicitlyAllowed(String endpoint, Boolean allowPlaintextEndpoint) {
        var failure = assertThrows(IllegalArgumentException.class,
                () -> new S3ObjectStoreConfig(endpoint, true, allowPlaintextEndpoint));

        assertTrue(failure.getMessage().contains("allowPlaintextEndpoint"),
                "the operator must learn which setting allows local testing");
        assertFalse(failure.getMessage().contains(URI.create(endpoint).getAuthority()),
                "the endpoint must not reach the startup log");
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://s3.example.com:0", "http://s3.example.com:65536"})
    void rejectsAPortThatCannotBeConnectedToByItsOwnName(String endpoint) {
        var failure = assertThrows(IllegalArgumentException.class,
                () -> new S3ObjectStoreConfig(endpoint, false, false));

        assertEquals("endpointOverride must use a port from 1 to 65535", failure.getMessage());
    }

    @Test
    void allowingPlaintextDoesNotAllowOtherSchemes() {
        assertThrows(IllegalArgumentException.class,
                () -> new S3ObjectStoreConfig("ftp://s3.example.com", false, true));
    }

    @ParameterizedTest
    @CsvSource({
            "HTTP://localhost:4566, true",
            "Http://localhost:4566, true",
            "HTTPS://s3.example.com, false",
            "Https://s3.example.com, false"
    })
    void treatsSchemeCaseInsensitively(String endpoint, boolean plaintext) {
        assertEquals(plaintext, new S3ObjectStoreConfig(endpoint, false, true).usesPlaintextEndpoint());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "",
            "   ",
            "s3.example.com",
            "/relative/path",
            "ftp://s3.example.com",
            "file:///etc/passwd",
            "https://",
            "http://[not a uri]"
    })
    void rejectsEndpointThatIsNotAnAbsoluteHttpUri(String endpoint) {
        assertThrows(IllegalArgumentException.class, () -> new S3ObjectStoreConfig(endpoint, false, true));
    }

    @Test
    void rejectedEndpointIsNotEchoedInTheMessage() {
        var secretish = "https://bucket-name.internal.example.com/with/a/path?token=" + SECRET_MARKER;

        var error = assertThrows(IllegalArgumentException.class,
                () -> new S3ObjectStoreConfig("ftp://" + secretish, false, true));

        assertFalse(String.valueOf(error.getMessage()).contains(SECRET_MARKER));
    }

    @Test
    void toStringRedactsConfiguration() {
        var rendered = new S3ObjectStoreConfig("https://s3.internal.example.com", true, false).toString();

        assertEquals("S3ObjectStoreConfig[redacted]", rendered);
        assertFalse(rendered.contains("s3.internal.example.com"));
    }
}
