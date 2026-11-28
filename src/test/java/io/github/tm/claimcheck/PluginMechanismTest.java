/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.github.tm.claimcheck.PluginCheckFilterFactory.PluginCheckFilter;
import io.github.tm.claimcheck.spi.InMemoryMappingSource;
import io.kroxylicious.proxy.bootstrap.FilterChainFactory;
import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.NamedFilterDefinition;
import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Proves that Kroxylicious resolves a third-party plugin interface ({@code MappingSource}) named in a
 * filter's YAML config, through {@code FilterFactoryContext.pluginInstance}. It uses the same classes the
 * proxy uses to read its config and to build a filter chain, with {@code ServiceLoader} discovery.
 */
class PluginMechanismTest {

    private static final ObjectMapper MAPPER = ConfigParser.createObjectMapper();

    private static final FilterFactoryContext NO_CONTEXT_NEEDED = new FilterFactoryContext() {
        @Override
        public FilterDispatchExecutor filterDispatchExecutor() {
            throw new UnsupportedOperationException();
        }

        @Override
        public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <P> Set<String> pluginImplementationNames(Class<P> pluginClass) {
            throw new UnsupportedOperationException();
        }
    };

    private static NamedFilterDefinition filterDefinition(String configYaml) throws JsonProcessingException {
        String yaml = """
                name: plugin-check
                type: PluginCheckFilterFactory
                config:
                """ + configYaml.indent(2);
        return MAPPER.readValue(yaml, NamedFilterDefinition.class);
    }

    private static PluginCheckFilter buildFilter(NamedFilterDefinition definition) {
        try (var chain = new FilterChainFactory(new ConfigParser(), List.of(definition))) {
            var filters = chain.createFilters(NO_CONTEXT_NEEDED);
            assertEquals(1, filters.size());
            return assertInstanceOf(PluginCheckFilter.class, filters.get(0).filter());
        }
    }

    @ParameterizedTest(name = "resolves the plugin by name \"{0}\"")
    @ValueSource(strings = { "InMemoryMappingSource", "io.github.tm.claimcheck.spi.InMemoryMappingSource" })
    void resolvesPluginNamedInConfig(String name) throws Exception {
        var filter = buildFilter(filterDefinition("mappingSource: " + name));

        assertInstanceOf(InMemoryMappingSource.class, filter.mappingSource());
        assertEquals(List.of("orders"), filter.mappingSource().names());
    }

    @Test
    void unknownPluginNameIsRejectedWhenReadingConfigAndListsKnownNames() {
        var failure = assertThrows(JsonProcessingException.class,
                () -> filterDefinition("mappingSource: NoSuchSource"));

        var cause = assertInstanceOf(UnknownPluginInstanceException.class, failure.getCause());
        assertTrue(cause.getMessage().contains("NoSuchSource"));
        assertTrue(cause.getMessage().contains("InMemoryMappingSource"));
    }

    @Test
    void missingPluginNameIsRejectedWhenReadingConfig() {
        assertThrows(JsonProcessingException.class, () -> filterDefinition("mappingSourceConfig: null"));
    }
}
