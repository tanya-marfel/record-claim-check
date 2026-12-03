/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

/**
 * Kroxylicious plugin interface for creating {@link ObjectStore} instances.
 *
 * <p>Implementations must provide a public no-arg constructor, be annotated with
 * {@code @Plugin(configType = ...)}, and be registered via
 * {@code META-INF/services/io.github.tm.claimcheck.spi.ObjectStoreFactory}.
 *
 * @param <C> the plugin's configuration type
 */
public interface ObjectStoreFactory<C> {

    /**
     * Creates a configured {@link ObjectStore} for the given plugin configuration.
     */
    ObjectStore create(C config);
}
