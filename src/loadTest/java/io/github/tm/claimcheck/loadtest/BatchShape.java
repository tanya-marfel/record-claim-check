/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/** A producer batch: how many values it holds and how large each one is. */
record BatchShape(int records, int valueBytes) {

    private static final Pattern SHAPE = Pattern.compile("([1-9][0-9]{0,5})x([1-9][0-9]{0,8})");

    static BatchShape parse(String text) {
        var matcher = SHAPE.matcher(text.strip());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("a batch shape is {records}x{bytes}, such as 8x2097152, not '" + text + "'");
        }
        return new BatchShape(Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2)));
    }

    static List<BatchShape> parseList(String text) {
        return Arrays.stream(text.strip().split("[ ,]+")).map(BatchShape::parse).toList();
    }

    long bytes() {
        return (long) records * valueBytes;
    }

    @Override
    public String toString() {
        return records + "x" + valueBytes;
    }
}
