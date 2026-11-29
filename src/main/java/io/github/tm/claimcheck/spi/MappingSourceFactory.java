/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

/**
 * Kroxylicious plugin interface for creating {@link MappingSource} instances.
 *
 * <p>Implementations must provide a public no-arg constructor, be annotated with
 * {@code @Plugin(configType = ...)}, and be registered via
 * {@code META-INF/services/io.github.tm.claimcheck.spi.MappingSourceFactory}.
 *
 * @param <C> the plugin's configuration type
 */
public interface MappingSourceFactory<C> {

    /**
     * Creates a configured {@link MappingSource} for the given plugin configuration.
     */
    MappingSource create(C config);
}
