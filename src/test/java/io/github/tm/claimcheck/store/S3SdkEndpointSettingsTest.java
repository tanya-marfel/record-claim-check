/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpServer;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.identity.spi.ResolveIdentityRequest;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.StsException;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Endpoints that the AWS SDK takes from its own settings, which no plugin configuration names.
 */
class S3SdkEndpointSettingsTest {

    private static final String ENDPOINT_HOST = "sdk-endpoint.example.invalid";
    private static final String PLAINTEXT_ENDPOINT = "http://" + ENDPOINT_HOST + ":4566";
    private static final String TLS_ENDPOINT = "https://" + ENDPOINT_HOST + ":4566";

    private static final String CONFIG_FILE_PROPERTY = "aws.configFile";
    private static final String CREDENTIALS_FILE_PROPERTY = "aws.sharedCredentialsFile";
    private static final String PROFILE_PROPERTY = "aws.profile";

    private static final List<String> TOUCHED_PROPERTIES = List.of(
            CONFIG_FILE_PROPERTY,
            CREDENTIALS_FILE_PROPERTY,
            PROFILE_PROPERTY,
            "aws.endpointUrl",
            "aws.endpointUrlS3",
            "aws.endpointUrlSts",
            "aws.webIdentityTokenFile",
            "aws.roleArn",
            "aws.region",
            "aws.disableEc2Metadata");

    private static final int ACCEPTED = 0;
    private static final int REJECTED = 3;
    private static final long CHILD_PATIENCE_SECONDS = 60;

    private static final StaticCredentialsProvider PROXY_IDENTITY = StaticCredentialsProvider.create(
            AwsBasicCredentials.create("test-access-key", "test-secret-key"));

    private final Map<String, String> originalProperties = new HashMap<>();

    @TempDir
    private Path directory;

    private Path configFile;
    private S3Clients clients;

    @BeforeEach
    void isolateFromTheMachinesAwsSettings() {
        TOUCHED_PROPERTIES.forEach(name -> originalProperties.put(name, System.getProperty(name)));
        TOUCHED_PROPERTIES.forEach(System::clearProperty);
        configFile = directory.resolve("config");
        System.setProperty(CONFIG_FILE_PROPERTY, configFile.toString());
        System.setProperty(CREDENTIALS_FILE_PROPERTY, directory.resolve("credentials").toString());
        System.setProperty(PROFILE_PROPERTY, "default");
    }

    @AfterEach
    void restoreSystemProperties() {
        if (clients != null) {
            clients.close();
        }
        originalProperties.forEach((name, value) -> {
            if (value == null) {
                System.clearProperty(name);
            } else {
                System.setProperty(name, value);
            }
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"aws.endpointUrlS3", "aws.endpointUrlSts", "aws.endpointUrl"})
    void startupRejectsAPlaintextEndpointFromASystemProperty(String property) {
        System.setProperty(property, PLAINTEXT_ENDPOINT);

        assertStartupRejected(S3ObjectStoreConfig.defaults());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "[default]\nendpoint_url = %s\n",
            "[default]\nservices = local\n[services local]\ns3 =\n  endpoint_url = %s\n",
            "[default]\nservices = local\n[services local]\nsts =\n  endpoint_url = %s\n"
    })
    void startupRejectsAPlaintextEndpointFromTheSharedConfigurationFile(String contents) {
        writeConfigFile(contents.formatted(PLAINTEXT_ENDPOINT));

        assertStartupRejected(S3ObjectStoreConfig.defaults());
    }

    @ParameterizedTest
    @ValueSource(strings = {"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS", "AWS_ENDPOINT_URL"})
    void startupRejectsAPlaintextEndpointFromTheEnvironment(String variable) throws Exception {
        var child = startStoreInAChildJvm(Map.of(variable, PLAINTEXT_ENDPOINT), false);

        assertEquals(REJECTED, child.exitCode(), child.output());
        assertTrue(child.output().contains("allowPlaintextEndpoint"), child.output());
        assertFalse(child.output().contains(ENDPOINT_HOST), "the endpoint must not reach the startup log");
    }

    @ParameterizedTest
    @ValueSource(strings = {"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS", "AWS_ENDPOINT_URL"})
    void startupAcceptsAnAllowedPlaintextEndpointFromTheEnvironment(String variable) throws Exception {
        var child = startStoreInAChildJvm(Map.of(variable, PLAINTEXT_ENDPOINT), true);

        assertEquals(ACCEPTED, child.exitCode(), child.output());
        assertFalse(child.output().contains(ENDPOINT_HOST), "the endpoint must not reach the startup log");
    }

    @Test
    void anHttpsEndpointFromTheSdksSettingsNeedsNoOptIn() {
        System.setProperty("aws.endpointUrlS3", TLS_ENDPOINT);
        System.setProperty("aws.endpointUrlSts", TLS_ENDPOINT);
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY);

        assertEquals(URI.create(TLS_ENDPOINT), s3EndpointInUse());
        assertNotNull(clients.credentialsFor(TestTargets.ORDERS));
    }

    @Test
    void anAllowedPlaintextS3EndpointIsUsed() {
        System.setProperty("aws.endpointUrlS3", PLAINTEXT_ENDPOINT);
        clients = new S3Clients(allowingPlaintext(), PROXY_IDENTITY);

        assertEquals(URI.create(PLAINTEXT_ENDPOINT), s3EndpointInUse());
    }

    @Test
    void anAllowedPlaintextStsEndpointIsUsed() throws IOException {
        var requests = new AtomicInteger();
        var server = stsServerCounting(requests);
        try {
            System.setProperty("aws.endpointUrlSts", "http://localhost:" + server.getAddress().getPort());
            clients = new S3Clients(allowingPlaintext(), PROXY_IDENTITY);
            var identity = clients.credentialsFor(TestTargets.ORDERS);

            assertThrows(CompletionException.class,
                    () -> identity.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

            assertTrue(requests.get() > 0, "the assume-role call must reach the allowed endpoint");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void theDefaultCredentialChainRecoversOnceAPlaintextSettingIsCorrected() throws IOException {
        var plaintextRequests = new AtomicInteger();
        var tlsConnections = new AtomicInteger();
        var now = new AtomicLong();
        var server = stsServerCounting(plaintextRequests);
        try (var tlsPort = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
            countConnections(tlsPort, tlsConnections);
            System.setProperty("aws.webIdentityTokenFile",
                    Files.writeString(directory.resolve("token"), "example-token").toString());
            System.setProperty("aws.roleArn", TestTargets.ORDERS_ROLE_ARN);
            System.setProperty("aws.region", TestTargets.ORDERS_REGION);
            System.setProperty("aws.disableEc2Metadata", "true");
            clients = S3Clients.withDefaultChain(
                    new S3ObjectStoreConfig("https://localhost:1", true, false), now::get);
            var credentials = clients.credentialsFor(TestTargets.ORDERS);
            writeStsEndpoint("http://localhost:" + server.getAddress().getPort());

            assertThrows(CompletionException.class,
                    () -> credentials.resolveIdentity(ResolveIdentityRequest.builder().build()).join());
            writeStsEndpoint("https://localhost:" + tlsPort.getLocalPort());
            now.addAndGet(SdkEndpointPolicy.REJECTION_BACKOFF.toNanos());
            assertThrows(CompletionException.class,
                    () -> credentials.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

            assertEquals(0, plaintextRequests.get(), "the web identity token must not be sent in plaintext");
            assertTrue(tlsConnections.get() > 0,
                    "a client the chain built from the rejected setting must not outlive the correction");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void theCredentialChainMayUseAnAllowedPlaintextEndpoint() throws IOException {
        var requests = new AtomicInteger();
        var server = stsServerCounting(requests);
        try {
            System.setProperty("aws.webIdentityTokenFile",
                    Files.writeString(directory.resolve("token"), "example-token").toString());
            System.setProperty("aws.roleArn", TestTargets.ORDERS_ROLE_ARN);
            System.setProperty("aws.region", TestTargets.ORDERS_REGION);
            System.setProperty("aws.endpointUrlSts", "http://localhost:" + server.getAddress().getPort());
            AwsCredentialsProvider chain = () -> {
                try (var webIdentity = WebIdentityTokenFileCredentialsProvider.create()) {
                    return webIdentity.resolveCredentials();
                }
            };
            clients = new S3Clients(allowingPlaintext(), chain);
            var credentials = clients.credentialsFor(TestTargets.ORDERS);

            assertThrows(CompletionException.class,
                    () -> credentials.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

            assertTrue(requests.get() > 0, "the web identity call must reach the allowed endpoint");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sdkClientsOutsideAProxyIdentityResolutionAreLeftAlone() throws IOException {
        var requests = new AtomicInteger();
        var server = stsServerCounting(requests);
        try (var unrelated = StsClient.builder()
                .region(Region.US_EAST_1)
                .credentialsProvider(PROXY_IDENTITY)
                .endpointOverride(URI.create("http://localhost:" + server.getAddress().getPort()))
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .build()) {
            assertThrows(StsException.class, unrelated::getCallerIdentity);

            assertTrue(requests.get() > 0, "the guard is registered for every client but must only act for ours");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aSettingsFileEditedAfterStartupDoesNotMoveTheS3ClientOfANewRegion() {
        writeS3Endpoint(TLS_ENDPOINT);
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY);
        writeS3Endpoint(PLAINTEXT_ENDPOINT);

        assertEquals(URI.create(TLS_ENDPOINT), s3EndpointInUse());
    }

    @Test
    void aSettingsFileEditedAfterStartupDoesNotMoveTheStsClientOfANewRegion() throws IOException {
        var plaintextRequests = new AtomicInteger();
        var tlsConnections = new AtomicInteger();
        var server = stsServerCounting(plaintextRequests);
        try (var tlsPort = new ServerSocket(0, 8, InetAddress.getLoopbackAddress())) {
            countConnections(tlsPort, tlsConnections);
            writeStsEndpoint("https://localhost:" + tlsPort.getLocalPort());
            clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY);
            writeStsEndpoint("http://localhost:" + server.getAddress().getPort());
            var credentials = clients.credentialsFor(TestTargets.ORDERS);

            assertThrows(CompletionException.class,
                    () -> credentials.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

            assertEquals(0, plaintextRequests.get(), "nothing may follow a setting that startup did not check");
            assertTrue(tlsConnections.get() > 0, "the assume-role call must use the setting read at startup");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aRefusedCredentialChainRequestDoesNotStopTheClientsOfANewRegionBeingBuilt() {
        AwsCredentialsProvider plaintextChain = () -> {
            ProxyIdentityTransportGuard.check("http");
            return PROXY_IDENTITY.resolveCredentials();
        };
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), plaintextChain);
        var credentials = clients.credentialsFor(TestTargets.ORDERS);
        assertThrows(CompletionException.class,
                () -> credentials.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

        assertNotNull(clients.clientFor(TestTargets.PAYMENTS));
    }

    @Test
    void aConfiguredEndpointTakesThePlaceOfTheSdksS3Setting() {
        System.setProperty("aws.endpointUrlS3", PLAINTEXT_ENDPOINT);
        clients = new S3Clients(new S3ObjectStoreConfig(TLS_ENDPOINT, false, false), PROXY_IDENTITY);

        assertEquals(URI.create(TLS_ENDPOINT), s3EndpointInUse());
    }

    @Test
    void aConfiguredEndpointDoesNotHideThePlaintextStsSettingThatTheCredentialChainReads() {
        System.setProperty("aws.endpointUrlSts", PLAINTEXT_ENDPOINT);

        assertStartupRejected(new S3ObjectStoreConfig("https://s3.example.com", false, false));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            ENDPOINT_HOST + "/path",
            "http://" + ENDPOINT_HOST + "/ not a uri",
            "ftp://" + ENDPOINT_HOST
    })
    void startupRejectsAnUnusableEndpointWithoutRepeatingIt(String endpoint) {
        System.setProperty("aws.endpointUrlS3", endpoint);

        var failure = assertThrows(IllegalStateException.class,
                () -> new S3ObjectStore().create(S3ObjectStoreConfig.defaults()).close());

        assertFalse(rendered(failure).contains(ENDPOINT_HOST), "the endpoint must not reach the startup log");
    }

    @ParameterizedTest
    @CsvSource({
            "aws.endpointUrlS3, https:/missing-host",
            "aws.endpointUrlSts, https:/missing-host",
            "aws.endpointUrlS3, https://sdk-endpoint.example.invalid:65536",
            "aws.endpointUrlSts, https://sdk-endpoint.example.invalid:65536",
            "aws.endpointUrlS3, http://sdk-endpoint.example.invalid:65536",
            "aws.endpointUrlSts, http:/missing-host",
            "aws.endpointUrlS3, ftp://sdk-endpoint.example.invalid"
    })
    void startupRejectsAnEndpointThatCannotBeConnectedToWithoutOfferingTheOptIn(String property, String endpoint) {
        System.setProperty(property, endpoint);

        var failure = assertThrows(IllegalStateException.class,
                () -> new S3ObjectStore().create(S3ObjectStoreConfig.defaults()).close());

        assertTrue(failure.getMessage().contains("a host and a port from 1 to 65535"), failure.getMessage());
        assertFalse(failure.getMessage().contains("allowPlaintextEndpoint"),
                "allowing plaintext would not make this endpoint usable");
        assertFalse(rendered(failure).contains(ENDPOINT_HOST), "the endpoint must not reach a log");
    }

    @Test
    void theCredentialChainSendsNothingInPlaintextWhenTheSettingTurnsAfterTheLastCheck() throws IOException {
        var requests = new AtomicInteger();
        var server = stsServerCounting(requests);
        try {
            System.setProperty("aws.webIdentityTokenFile",
                    Files.writeString(directory.resolve("token"), "example-token").toString());
            System.setProperty("aws.roleArn", TestTargets.ORDERS_ROLE_ARN);
            System.setProperty("aws.region", TestTargets.ORDERS_REGION);
            AwsCredentialsProvider chainBuiltAfterTheSettingTurns = () -> {
                writeConfigFile("[default]\nservices = local\n[services local]\nsts =\n  endpoint_url = "
                        + "http://localhost:" + server.getAddress().getPort() + "\n");
                try (var chain = WebIdentityTokenFileCredentialsProvider.create()) {
                    return chain.resolveCredentials();
                }
            };
            clients = new S3Clients(new S3ObjectStoreConfig("https://localhost:1", true, false),
                    chainBuiltAfterTheSettingTurns);
            var credentials = clients.credentialsFor(TestTargets.ORDERS);

            var failure = assertThrows(CompletionException.class,
                    () -> credentials.resolveIdentity(ResolveIdentityRequest.builder().build()).join());

            assertEquals(0, requests.get(), "the web identity token must not be sent in plaintext");
            assertFalse(rendered(failure).contains("localhost:" + server.getAddress().getPort()),
                    "the endpoint must not reach a log");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anS3RequestWithItsOwnCredentialsNeverAsksForTheProxyIdentity() {
        var resolutions = new AtomicInteger();
        AwsCredentialsProvider countingIdentity = () -> {
            resolutions.incrementAndGet();
            return PROXY_IDENTITY.resolveCredentials();
        };
        clients = new S3Clients(new S3ObjectStoreConfig("https://localhost:1", true, false), countingIdentity);
        var request = PutObjectRequest.builder()
                .bucket(TestTargets.ORDERS_BUCKET)
                .key("claim-checks/example")
                .overrideConfiguration(override -> override.credentialsProvider(PROXY_IDENTITY))
                .build();
        var client = clients.clientFor(TestTargets.ORDERS);

        assertThrows(CompletionException.class,
                () -> client.putObject(request, AsyncRequestBody.fromString("value")).join());

        assertEquals(0, resolutions.get(),
                "resolving it reads the shared configuration file, which must not happen on an event loop");
    }

    @Test
    void aFailedStartupCheckClosesTheProxyIdentityItCreated() {
        System.setProperty("aws.endpointUrlS3", PLAINTEXT_ENDPOINT);
        var identity = new CloseCountingIdentity();

        assertThrows(IllegalStateException.class,
                () -> S3Clients.owning(S3ObjectStoreConfig.defaults(), () -> identity));

        assertEquals(1, identity.closes.get(), "nothing else holds the identity once startup has failed");
    }

    private void writeS3Endpoint(String endpoint) {
        writeConfigFile("[default]\nservices = local\n[services local]\ns3 =\n  endpoint_url = "
                + endpoint + "\n");
    }

    private void writeStsEndpoint(String endpoint) {
        writeConfigFile("[default]\nservices = local\n[services local]\nsts =\n  endpoint_url = "
                + endpoint + "\n");
    }

    private static void countConnections(ServerSocket socket, AtomicInteger connections) {
        var acceptor = new Thread(() -> {
            while (!socket.isClosed()) {
                try (var accepted = socket.accept()) {
                    connections.incrementAndGet();
                } catch (IOException e) {
                    return;
                }
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private static HttpServer stsServerCounting(AtomicInteger requests) throws IOException {
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.sendResponseHeaders(403, -1);
            exchange.close();
        });
        server.start();
        return server;
    }

    private static void assertStartupRejected(S3ObjectStoreConfig config) {
        var failure = assertThrows(IllegalStateException.class,
                () -> new S3ObjectStore().create(config).close());

        assertNamesTheOptInAndNotTheEndpoint(failure);
    }

    private static void assertNamesTheOptInAndNotTheEndpoint(Throwable failure) {
        assertTrue(failure.getMessage().contains("allowPlaintextEndpoint"),
                "the operator must learn which setting allows local testing");
        assertFalse(rendered(failure).contains(ENDPOINT_HOST), "the endpoint must not reach a log");
    }

    private static String rendered(Throwable failure) {
        var text = new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }

    private static S3ObjectStoreConfig allowingPlaintext() {
        return new S3ObjectStoreConfig(null, true, true);
    }

    private URI s3EndpointInUse() {
        return clients.clientFor(TestTargets.ORDERS).serviceClientConfiguration().endpointOverride().orElseThrow();
    }

    private void writeConfigFile(String contents) {
        try {
            Files.writeString(configFile, contents);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Child startStoreInAChildJvm(Map<String, String> awsVariables, boolean allowPlaintext) throws Exception {
        var output = directory.resolve("child.log");
        var builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"),
                StoreStartup.class.getName(),
                Boolean.toString(allowPlaintext))
                .redirectErrorStream(true)
                .redirectOutput(output.toFile());
        var environment = builder.environment();
        environment.keySet().removeIf(name -> name.startsWith("AWS_"));
        environment.put("AWS_CONFIG_FILE", configFile.toString());
        environment.put("AWS_SHARED_CREDENTIALS_FILE", directory.resolve("credentials").toString());
        environment.putAll(awsVariables);

        var process = builder.start();
        if (!process.waitFor(CHILD_PATIENCE_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("the child JVM did not finish");
        }
        return new Child(process.exitValue(), Files.readString(output, StandardCharsets.UTF_8));
    }

    private static final class CloseCountingIdentity implements AwsCredentialsProvider, SdkAutoCloseable {

        private final AtomicInteger closes = new AtomicInteger();

        @Override
        public AwsCredentials resolveCredentials() {
            return PROXY_IDENTITY.resolveCredentials();
        }

        @Override
        public void close() {
            closes.incrementAndGet();
        }
    }

    private record Child(int exitCode, String output) {
    }

    /**
     * Creates the store the way the filter does at proxy startup, in a JVM whose environment a test
     * controls.
     */
    static final class StoreStartup {

        private StoreStartup() {
        }

        public static void main(String[] args) {
            var config = new S3ObjectStoreConfig(null, false, Boolean.parseBoolean(args[0]));
            try (var store = new S3ObjectStore().create(config)) {
                System.exit(ACCEPTED);
            } catch (IllegalStateException e) {
                e.printStackTrace();
                System.exit(REJECTED);
            }
        }
    }
}
