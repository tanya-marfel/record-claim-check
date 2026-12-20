/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.e2e;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;

/**
 * Marks a test class that needs the kind cluster from {@code deploy/kind/up.sh}. {@code ./gradlew check}
 * leaves these classes out, and {@code ./gradlew e2eKind} runs only them.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Tag(KindE2e.TAG)
@Timeout(value = 25, unit = TimeUnit.MINUTES)
@interface KindE2e {

    String TAG = "kind-e2e";
}
