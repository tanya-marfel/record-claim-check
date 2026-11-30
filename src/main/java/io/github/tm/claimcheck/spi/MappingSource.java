/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.List;

/**
 * Live, configured source of storage mappings returned by {@link MappingSourceFactory}.
 */
public interface MappingSource extends AutoCloseable {

    /**
     * Loads the current mappings synchronously (used at proxy startup).
     *
     * @throws MappingSourceException if the backing source cannot be read or parsed
     */
    List<RawStorageMapping> load();

    /**
     * Starts observing changes and delivers updates or reload failures to {@code listener}.
     */
    void watch(MappingChangeListener listener);

    /**
     * Releases any resources held by this source (watchers, executors, clients).
     * Invoked from {@code FilterFactory.close}.
     */
    @Override
    void close();
}
