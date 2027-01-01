/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.io.UncheckedIOException;
import java.util.Map;

/** A proxy under memory pressure can miss a check, so only several misses in a row mean it is gone. */
final class ProxyWatch {

    private static final int FAILED_CHECKS_BEFORE_THE_PROXY_IS_GONE = 3;

    private final ProxyProbe proxy;
    private int failedChecksInARow;
    private double nettyPeakBytes;

    ProxyWatch(ProxyProbe proxy) {
        this.proxy = proxy;
    }

    void check() {
        if (!proxy.isLive()) {
            failedChecksInARow++;
            return;
        }
        failedChecksInARow = 0;
        try {
            nettyPeakBytes = Math.max(nettyPeakBytes, proxy.metrics().sum("netty_allocator_memory_used", Map.of()));
        } catch (UncheckedIOException e) {
            System.err.println("a memory sample was missed");
        }
    }

    boolean isGone() {
        return failedChecksInARow >= FAILED_CHECKS_BEFORE_THE_PROXY_IS_GONE;
    }

    double nettyPeakBytes() {
        return nettyPeakBytes;
    }

    /** The final probe counts as one more check, and the counters are only read from a proxy that answered it. */
    Verdict conclude() {
        if (!isGone()) {
            check();
        }
        if (isGone()) {
            return new Verdict("no: counters lost", false);
        }
        return failedChecksInARow == 0
                ? new Verdict("yes", true)
                : new Verdict("unknown: counters lost", false);
    }

    record Verdict(String stayedUp, boolean countersReadable) {
    }
}
