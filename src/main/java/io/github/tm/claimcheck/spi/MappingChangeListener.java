/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.List;

/**
 * Receives dynamic mapping updates and reload failures from a {@link MappingSource}.
 */
public interface MappingChangeListener {

    /**
     * Called when the source produces a new complete list of raw mappings.
     */
    void onMappings(List<RawStorageMapping> mappings);

    /**
     * Called when a reload attempt fails; the core retains the last good snapshot.
     */
    void onFailure(Throwable cause);
}
