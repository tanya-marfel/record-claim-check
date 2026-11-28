/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.spi;

import java.util.List;

/**
 * Placeholder plugin interface. It only exists to prove that Kroxylicious loads third-party plugin
 * interfaces; the real methods arrive with the storage mapping work.
 */
public interface MappingSource {

    List<String> names();
}
