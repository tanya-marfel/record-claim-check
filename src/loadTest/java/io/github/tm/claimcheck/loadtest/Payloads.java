/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.loadtest;

import java.nio.ByteBuffer;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32C;

/**
 * Incompressible values that differ from each other, so that every record is its own object in the
 * store, each with the checksum that a consumer needs to see it was restored unchanged.
 */
final class Payloads {

    private final byte[] template;
    private final AtomicLong sequence = new AtomicLong(new SplittableRandom().nextLong());

    Payloads(int valueBytes) {
        template = new byte[valueBytes];
        new SplittableRandom().nextBytes(template);
    }

    byte[] next() {
        var value = template.clone();
        var id = ByteBuffer.allocate(Long.BYTES).putLong(sequence.incrementAndGet()).array();
        System.arraycopy(id, 0, value, 0, Math.min(id.length, value.length));
        return value;
    }

    static byte[] checksum(byte[] value) {
        var crc = new CRC32C();
        crc.update(value);
        return ByteBuffer.allocate(Integer.BYTES).putInt((int) crc.getValue()).array();
    }
}
