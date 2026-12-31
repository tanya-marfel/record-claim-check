/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * Counts the credential lookups that {@link AsyncCredentialsProvider} refuses under load. They are
 * not tagged with the role or the topic: a role ARN names an account, and a topic name is chosen by
 * clients. Lookups refused because their provider is closing are not counted, as that is shutdown or
 * eviction rather than load.
 */
final class CredentialLookupMetrics {

    static final String LOOKUPS_REJECTED = "claim_check_credential_lookups_rejected";

    private final Counter rejectedAtWaiterLimit;
    private final Counter rejectedByFullQueue;

    CredentialLookupMetrics(MeterRegistry registry) {
        this.rejectedAtWaiterLimit = rejected(registry, "waiter_limit");
        this.rejectedByFullQueue = rejected(registry, "queue_full");
    }

    void rejectedAtWaiterLimit() {
        rejectedAtWaiterLimit.increment();
    }

    void rejectedByFullQueue() {
        rejectedByFullQueue.increment();
    }

    private static Counter rejected(MeterRegistry registry, String cause) {
        return Counter.builder(LOOKUPS_REJECTED)
                .description("Credential lookups refused under load, by cause")
                .tag("cause", cause)
                .register(registry);
    }
}
