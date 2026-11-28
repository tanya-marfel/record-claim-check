/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import com.fasterxml.jackson.annotation.JsonProperty;

import io.github.tm.claimcheck.spi.MappingSource;
import io.kroxylicious.proxy.plugin.PluginImplConfig;
import io.kroxylicious.proxy.plugin.PluginImplName;

/**
 * Throwaway filter config for the plugin mechanism check. It names a {@link MappingSource}
 * implementation the same way the real filter config will.
 */
public record PluginCheckConfig(
                                @JsonProperty(required = true) @PluginImplName(MappingSource.class) String mappingSource,
                                @JsonProperty @PluginImplConfig(implNameProperty = "mappingSource") Object mappingSourceConfig) {
}
