/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.List;

import io.kroxylicious.proxy.plugin.Plugin;

/**
 * Test implementation of {@link MappingSource}, registered through
 * {@code src/test/resources/META-INF/services}.
 */
@Plugin(configType = Void.class)
public class InMemoryMappingSource implements MappingSource {

    @Override
    public List<String> names() {
        return List.of("orders");
    }
}
