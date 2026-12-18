/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.store;

/**
 * Character tests that accept only the ASCII range, for values that are rendered into names and
 * log lines and must stay plain.
 */
final class Ascii {

    private static final char LAST_ASCII_CHARACTER = 127;

    private Ascii() {
    }

    /**
     * {@link Character#isLetterOrDigit(char)} restricted to ASCII, so a letter or digit from
     * another script does not count.
     */
    static boolean isLetterOrDigit(char c) {
        return c <= LAST_ASCII_CHARACTER && Character.isLetterOrDigit(c);
    }
}
