/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.Objects;

import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;

/**
 * An {@link StsClient} whose {@code sts:AssumeRole} failures carry none of the text the SDK was
 * given, so that one is safe to render wherever it ends up.
 *
 * <p>Redacting a failure where a request reports it is too late for the credentials providers
 * built here. They refresh in the background, and the SDK logs an exception that escapes a
 * background refresh itself, at WARN, before this store ever sees it. Those exceptions quote what
 * the call was given: a denial names the proxy's identity and the role it tried to assume, and a
 * connection failure names the configured endpoint. The redaction therefore happens as the failure
 * leaves the STS call, which covers the background refresh and the blocking resolve alike.
 *
 * <p>The replacement keeps the reason {@link S3Failures} classified the failure as, so a request
 * that waits on a refresh which failed still reports a denial as a denial rather than as an
 * unclassified error (ADR 0004).
 *
 * <p>Closing this client does not close the client it delegates to. {@link S3Clients} groups a
 * region's STS client with the providers that refresh through it and closes the group in order, so
 * a provider that closed the shared client would strand the providers beside it.
 */
record RedactingStsClient(StsClient delegate, String roleSessionName) implements StsClient {

    RedactingStsClient {
        Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(roleSessionName, "roleSessionName");
    }

    @Override
    public AssumeRoleResponse assumeRole(AssumeRoleRequest request) {
        try {
            return delegate.assumeRole(request);
        } catch (RuntimeException failure) {
            throw S3Failures.assumeRoleFailed(roleSessionName, failure);
        }
    }

    @Override
    public String serviceName() {
        return delegate.serviceName();
    }

    @Override
    public void close() {
    }

    /**
     * Names the session only, so that neither the delegate's configuration nor the role reaches a
     * log through a client the SDK happens to render.
     */
    @Override
    public String toString() {
        return "RedactingStsClient[session=" + roleSessionName + "]";
    }
}
