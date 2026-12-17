/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import org.junit.jupiter.api.Test;

import io.netty.channel.embedded.EmbeddedChannel;

import io.kroxylicious.proxy.config.ConfigParser;
import io.kroxylicious.proxy.config.ServiceBasedPluginFactoryRegistry;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.internal.filter.NettyFilterContext;
import io.kroxylicious.proxy.plugin.Plugin;

import io.github.tm.claimcheck.spi.ObjectStore;
import io.github.tm.claimcheck.spi.ObjectStoreFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3ObjectStoreTest {

    private static final String PLUGIN_NAME = "S3ObjectStore";

    @Test
    void isDiscoverableUnderTheNameTheFilterConfigurationUses() {
        var channel = new EmbeddedChannel();
        try {
            var registry = new ServiceBasedPluginFactoryRegistry();
            FilterFactoryContext context = new NettyFilterContext(channel.eventLoop(), registry);

            assertTrue(context.pluginImplementationNames(ObjectStoreFactory.class).contains(PLUGIN_NAME));

            var bySimpleName = context.pluginInstance(ObjectStoreFactory.class, PLUGIN_NAME);
            var byFqcn = context.pluginInstance(ObjectStoreFactory.class, S3ObjectStore.class.getName());

            assertInstanceOf(S3ObjectStore.class, bySimpleName);
            assertInstanceOf(S3ObjectStore.class, byFqcn);
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    void declaresItsConfigurationTypeToTheProxy() {
        var configParser = new ConfigParser();

        assertEquals(S3ObjectStoreConfig.class,
                configParser.pluginFactory(ObjectStoreFactory.class).configType(PLUGIN_NAME));
        assertEquals(S3ObjectStoreConfig.class,
                S3ObjectStore.class.getAnnotation(Plugin.class).configType());
    }

    @Test
    void createsAStoreForTheGivenConfiguration() {
        try (ObjectStore store = new S3ObjectStore().create(new S3ObjectStoreConfig("https://s3.example.com", true))) {
            assertInstanceOf(S3Store.class, store);
        }
    }

    @Test
    void absentConfigurationFallsBackToTlsRegionalEndpoints() {
        try (ObjectStore store = new S3ObjectStore().create(null)) {
            assertNotNull(store);
        }
    }
}
