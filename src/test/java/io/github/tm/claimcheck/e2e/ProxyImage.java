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
 * Marks a test class that runs the packaged proxy image in containers. {@code ./gradlew check} leaves
 * these classes out, and {@code ./gradlew e2eImage} builds the image and runs only them.
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Tag(ProxyImage.TAG)
@Timeout(value = 10, unit = TimeUnit.MINUTES)
@interface ProxyImage {

    String TAG = "proxy-image";
}
