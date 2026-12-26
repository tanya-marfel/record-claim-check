/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

/**
 * The proxy's own identity, as handed to every AWS client.
 *
 * <p>Closing an SDK client closes every closeable value in its configuration, the credentials
 * provider included, and one identity backs every regional client. This class is deliberately not
 * closeable, so the SDK leaves it alone and {@link S3Clients#close()} disposes of it once, after
 * every client that used it has stopped.
 *
 * <p>It resolves under {@link ProxyIdentityTransportGuard}, so that whatever the provider sends to
 * obtain the identity follows the endpoint policy. A provider that had a request refused is
 * replaced once {@link SdkEndpointPolicy#REJECTION_BACKOFF} has passed: the default credential
 * chain keeps the clients it built, with the endpoint they were built with, so correcting the
 * setting would otherwise not reach it until the proxy restarted. The replaced provider is closed
 * when the last resolution using it has returned.
 *
 * <p>Once disposed it resolves nothing: a resolution can arrive after {@link S3Clients#close()} has
 * stopped waiting for it, and the provider it would use is closed.
 */
final class ProxyIdentity implements AwsCredentialsProvider {

    private static final Logger LOGGER = LoggerFactory.getLogger(ProxyIdentity.class);

    private final Supplier<AwsCredentialsProvider> factory;
    private final boolean owned;
    private final SdkEndpointPolicy endpoints;
    private final LongSupplier nanoTime;

    private Source current;
    private boolean disposed;

    /**
     * @param factory creates the provider, and each replacement for it
     * @param owned   whether providers from {@code factory} are closed here
     */
    ProxyIdentity(
            Supplier<AwsCredentialsProvider> factory,
            boolean owned,
            SdkEndpointPolicy endpoints,
            LongSupplier nanoTime
    ) {
        this.factory = factory;
        this.owned = owned;
        this.endpoints = endpoints;
        this.nanoTime = nanoTime;
        this.current = new Source(factory.get());
    }

    @Override
    public AwsCredentials resolveCredentials() {
        var source = acquire();
        try {
            return ProxyIdentityTransportGuard.during(
                    protocol -> requireAllowedRequest(source, protocol), source.provider::resolveCredentials);
        } finally {
            release(source);
        }
    }

    synchronized void dispose() {
        if (!disposed) {
            disposed = true;
            retire(current);
        }
    }

    @Override
    public String toString() {
        return "ProxyIdentity";
    }

    private void requireAllowedRequest(Source source, String protocol) {
        try {
            endpoints.requireAllowedRequest(protocol);
        } catch (IllegalStateException e) {
            refused(source);
            throw e;
        }
    }

    private synchronized void refused(Source source) {
        if (source.refusedAt == null) {
            source.refusedAt = nanoTime.getAsLong();
        }
    }

    private synchronized Source acquire() {
        if (disposed) {
            throw new IllegalStateException("The proxy identity is disposed");
        }
        if (isDueForReplacement(current)) {
            var replaced = current;
            current = new Source(factory.get());
            retire(replaced);
        }
        current.users++;
        return current;
    }

    private synchronized void release(Source source) {
        source.users--;
        closeIfRetiredAndUnused(source);
    }

    private boolean isDueForReplacement(Source source) {
        return source.refusedAt != null
                && nanoTime.getAsLong() - source.refusedAt >= SdkEndpointPolicy.REJECTION_BACKOFF.toNanos();
    }

    private void retire(Source source) {
        source.retired = true;
        closeIfRetiredAndUnused(source);
    }

    private void closeIfRetiredAndUnused(Source source) {
        if (owned && source.retired && source.users == 0 && source.provider instanceof SdkAutoCloseable closeable) {
            try {
                closeable.close();
            } catch (RuntimeException e) {
                LOGGER.warn("Closing a credentials provider failed: {}", e.getClass().getSimpleName());
            }
        }
    }

    /** One provider and its use. Every field but the provider is guarded by the enclosing instance. */
    private static final class Source {

        private final AwsCredentialsProvider provider;
        private Long refusedAt;
        private int users;
        private boolean retired;

        private Source(AwsCredentialsProvider provider) {
            this.provider = provider;
        }
    }
}
