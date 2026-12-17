/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

import java.util.Locale;

/**
 * The S3 operations {@link S3Store} performs, named the way a reported failure names them.
 */
enum S3Operation {
    PUT,
    GET;

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }
}
