/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

import io.github.tm.claimcheck.spi.StorageTarget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3ClientsTest {

    private static final StaticCredentialsProvider PROXY_IDENTITY =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("test-access-key", "test-secret-key"));

    private S3Clients clients;

    @AfterEach
    void tearDown() {
        if (clients != null) {
            clients.close();
        }
    }

    @Test
    void reusesOneClientPerRegion() {
        clients = newClients();

        var first = clients.clientFor(target("eu-west-1", "orders.large", "role/claim-check/orders"));
        var second = clients.clientFor(target("eu-west-1", "orders.other", "role/claim-check/other"));
        var otherRegion = clients.clientFor(target("us-east-1", "orders.large", "role/claim-check/orders"));

        assertSame(first, second, "mappings sharing a region share one client and connection pool");
        assertNotSame(first, otherRegion);
    }

    @Test
    void reusesOneCredentialsProviderPerRoleExternalIdRegionAndTopic() {
        clients = newClients();
        var target = target("eu-west-1", "orders.large", "role/claim-check/orders");

        var first = clients.credentialsFor(target);
        var second = clients.credentialsFor(target);

        assertSame(first, second);
    }

    @Test
    void separatesCredentialsProvidersThatDifferInRoleOrTopic() {
        clients = newClients();
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");

        var byRole = clients.credentialsFor(target("eu-west-1", "orders.large", "role/claim-check/other"));
        var byTopic = clients.credentialsFor(target("eu-west-1", "orders.small", "role/claim-check/orders"));
        var byRegion = clients.credentialsFor(target("us-east-1", "orders.large", "role/claim-check/orders"));
        var baseline = clients.credentialsFor(orders);

        assertNotSame(baseline, byRole);
        assertNotSame(baseline, byTopic);
        assertNotSame(baseline, byRegion);
    }

    @Test
    void closeIsIdempotentAndRefusesLaterUse() {
        clients = newClients();
        clients.clientFor(target("eu-west-1", "orders.large", "role/claim-check/orders"));

        clients.close();
        clients.close();

        assertThrows(IllegalStateException.class,
                () -> clients.clientFor(target("eu-west-1", "orders.large", "role/claim-check/orders")));
    }

    @Test
    void acceptsAPlaintextEndpointForLocalDevelopment() {
        clients = new S3Clients(new S3ObjectStoreConfig("http://localhost:4566", true), PROXY_IDENTITY);

        var client = clients.clientFor(target("us-east-1", "orders.large", "role/claim-check/orders"));

        assertTrue(client != null);
    }

    @ParameterizedTest
    @CsvSource({
            "orders.large, claim-check-orders.large",
            "orders_large, claim-check-orders_large",
            "orders-large, claim-check-orders-large",
            "Orders.Large, claim-check-Orders.Large",
            "a, claim-check-a"
    })
    void roleSessionNameIsPrefixedAndKeepsKafkaTopicCharacters(String topic, String expected) {
        assertEquals(expected, S3Clients.roleSessionName(topic));
    }

    @Test
    void roleSessionNameReplacesCharactersStsDoesNotAccept() {
        var sessionName = S3Clients.roleSessionName("orders/large payloads:v1#é");

        assertEquals("claim-check-orders-large-payloads-v1--", sessionName);
    }

    @Test
    void roleSessionNameIsTruncatedToTheStsLimit() {
        var sessionName = S3Clients.roleSessionName("t".repeat(200));

        assertEquals(64, sessionName.length());
        assertTrue(sessionName.startsWith("claim-check-t"));
    }

    @Test
    void roleSessionNameCarriesNothingButTheTopic() {
        var sessionName = S3Clients.roleSessionName("orders.large");

        assertEquals("claim-check-orders.large", sessionName);
    }

    @Test
    void closingAClientDoesNotCloseTheSharedProxyIdentity() {
        // Closing an SDK client closes every closeable value in its configuration. The same
        // identity signs for every regional client, so it must not be handed over to any of them.
        var identity = new TrackingIdentity();
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), identity);
        clients.clientFor(target("eu-west-1", "orders.large", "role/claim-check/orders"));
        clients.credentialsFor(target("eu-west-1", "orders.large", "role/claim-check/orders"));

        clients.close();
        clients = null;

        assertFalse(identity.closed,
                "a caller-supplied identity outlives the clients that signed with it");
    }

    @Test
    void evictingARegionAlsoDropsTheCredentialsProvidersBuiltFromItsStsClient() {
        // A provider refreshes through its region's STS client. If the two could be evicted
        // independently, a cached provider would keep retrying through a closed client.
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 1, 8);
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");
        var first = clients.credentialsFor(orders);

        clients.credentialsFor(target("us-east-1", "orders.large", "role/claim-check/orders"));
        var afterEviction = clients.credentialsFor(orders);

        assertNotSame(first, afterEviction,
                "a provider must not outlive the STS client it was built from");
    }

    @Test
    void aRegionsClientsAreRebuiltTogetherAfterEviction() {
        clients = new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY, 1, 8);
        var orders = target("eu-west-1", "orders.large", "role/claim-check/orders");
        var first = clients.clientFor(orders);

        clients.clientFor(target("us-east-1", "orders.large", "role/claim-check/orders"));

        assertNotSame(first, clients.clientFor(orders));
    }

    private S3Clients newClients() {
        return new S3Clients(S3ObjectStoreConfig.defaults(), PROXY_IDENTITY);
    }

    /**
     * Stands in for a workload-identity provider, which is closeable and must keep refreshing
     * for as long as any client is still signing with it.
     */
    private static final class TrackingIdentity implements AwsCredentialsProvider, SdkAutoCloseable {

        private volatile boolean closed;

        @Override
        public AwsBasicCredentials resolveCredentials() {
            return AwsBasicCredentials.create("test-access-key", "test-secret-key");
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static StorageTarget target(String region, String topic, String rolePath) {
        return new StorageTarget(
                "orders-large-payloads",
                "example-claim-checks-orders",
                region,
                "arn:aws:iam::111122223333:" + rolePath,
                "111122223333",
                "example-external-id-change-me",
                topic
        );
    }
}
