/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.function.Consumer;
import java.util.function.Supplier;

import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;

/**
 * Stops a plaintext request before it is sent while the proxy identity is being resolved, unless
 * plaintext is allowed. The default credential chain builds its own clients, whenever it first
 * needs them, and does not expose them, so checking the settings beforehand cannot bind what those
 * clients send to what was checked.
 *
 * <p>The AWS SDK finds this class through
 * {@code software/amazon/awssdk/global/handlers/execution.interceptors} and adds it to every SDK
 * client on the classpath. It does nothing except on a thread that is inside {@link #during}, so
 * other plugins' clients are not affected. It is public only because the SDK instantiates it.
 */
public final class ProxyIdentityTransportGuard implements ExecutionInterceptor {

    private static final ThreadLocal<Consumer<String>> RESOLVING = new ThreadLocal<>();

    /** Runs {@code resolution}, handing {@code protocolCheck} the protocol of each request it sends. */
    static <T> T during(Consumer<String> protocolCheck, Supplier<T> resolution) {
        var outer = RESOLVING.get();
        RESOLVING.set(protocolCheck);
        try {
            return resolution.get();
        } finally {
            if (outer == null) {
                RESOLVING.remove();
            } else {
                RESOLVING.set(outer);
            }
        }
    }

    /** Applies the check of the resolution this thread is inside, if it is inside one. */
    static void check(String protocol) {
        var protocolCheck = RESOLVING.get();
        if (protocolCheck != null) {
            protocolCheck.accept(protocol);
        }
    }

    @Override
    public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes executionAttributes) {
        check(context.httpRequest().protocol());
    }
}
