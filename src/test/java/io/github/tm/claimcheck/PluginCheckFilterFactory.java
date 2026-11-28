/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.util.concurrent.CompletionStage;

import io.github.tm.claimcheck.spi.MappingSource;
import io.kroxylicious.kafka.common.message.RequestHeaderData;
import io.kroxylicious.kafka.common.protocol.ApiKeys;
import io.kroxylicious.kafka.common.protocol.ApiMessage;
import io.kroxylicious.proxy.filter.Filter;
import io.kroxylicious.proxy.filter.FilterContext;
import io.kroxylicious.proxy.filter.FilterFactory;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.filter.RequestFilter;
import io.kroxylicious.proxy.filter.RequestFilterResult;
import io.kroxylicious.proxy.plugin.Plugin;
import io.kroxylicious.proxy.plugin.PluginConfigurationException;

/**
 * Throwaway factory that resolves a {@link MappingSource} in {@code initialize}, the way the real
 * filter factory will, and hands it to the filter it creates.
 */
@Plugin(configType = PluginCheckConfig.class)
public class PluginCheckFilterFactory implements FilterFactory<PluginCheckConfig, MappingSource> {

    /**
     * A filter that forwards every request and holds the plugin the factory resolved. Kroxylicious
     * rejects a filter that implements none of the specific filter interfaces, so a bare
     * {@link Filter} is not enough.
     */
    public record PluginCheckFilter(MappingSource mappingSource) implements RequestFilter {

        @Override
        public CompletionStage<RequestFilterResult> onRequest(ApiKeys apiKey, short apiVersion, RequestHeaderData header,
                                                              ApiMessage request, FilterContext context) {
            return context.forwardRequest(header, request);
        }
    }

    @Override
    public MappingSource initialize(FilterFactoryContext context, PluginCheckConfig config) throws PluginConfigurationException {
        return context.pluginInstance(MappingSource.class, config.mappingSource());
    }

    @Override
    public Filter createFilter(FilterFactoryContext context, MappingSource mappingSource) {
        return new PluginCheckFilter(mappingSource);
    }
}
