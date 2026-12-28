/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck.envelope;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;

public class EnvelopeCodec {

    private static final byte[] MAGIC = {'K', 'R', 'C', '1'};
    private static final byte VERSION = 1;
    private static final int HEADER_SIZE = 4 + 1 + 8 + 32 + 1;
    static final int DIGEST_SIZE = 32;
    static final int MAX_STORAGE_ID_LENGTH = 253;

    public byte[] encode(ClaimCheckEnvelope envelope) {
        byte[] storageId = envelope.storageId().getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(HEADER_SIZE + storageId.length)
                .put(MAGIC).put(VERSION)
                .putLong(envelope.originalSize())
                .put(envelope.sha256())
                .put((byte) storageId.length)
                .put(storageId)
                .array();
    }

    public Optional<ClaimCheckEnvelope> decode(byte[] value) {
        if (value == null || !startsWithMagic(value)) {
            return Optional.empty();
        }
        if (value.length < HEADER_SIZE) {
            throw new InvalidEnvelopeException("truncated envelope");
        }
        var buf = ByteBuffer.wrap(value, MAGIC.length, value.length - MAGIC.length);
        if (buf.get() != VERSION) {
            throw new InvalidEnvelopeException("unsupported envelope version");
        }
        long size = buf.getLong();
        if (size < 0) {
            throw new InvalidEnvelopeException("invalid original size");
        }

        byte[] digest = new byte[DIGEST_SIZE];
        buf.get(digest);

        int storageIdLength = readStorageIdLength(buf);

        var storageId = readStorageId(storageIdLength, buf);

        return Optional.of(new ClaimCheckEnvelope(size, digest, storageId));
    }

    /**
     * Decodes a claim-check envelope from {@code value} without mutating its position or limit.
     *
     * <p>Checks the 4-byte magic prefix directly on the buffer so ordinary record values return
     * {@link Optional#empty()} without copying bytes.
     */
    public Optional<ClaimCheckEnvelope> decodeBuffer(ByteBuffer value) {
        if (!startsWithMagic(value)) {
            return Optional.empty();
        }
        var bytes = new byte[value.remaining()];
        value.duplicate().get(bytes);
        return decode(bytes);
    }

    private String readStorageId(int storageIdLength, ByteBuffer buf) {
        var storageIdBytes = new byte[storageIdLength];            // safe: storageIdLength == bytes left
        buf.get(storageIdBytes);

        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(storageIdBytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw new InvalidEnvelopeException("storage id is not valid UTF-8", e);
        }
    }

    private int readStorageIdLength(ByteBuffer buf) {
        int storageIdLength = buf.get() & 0xFF;      // unsigned
        if (storageIdLength == 0 || storageIdLength > MAX_STORAGE_ID_LENGTH || storageIdLength != buf.remaining()) {
            throw new InvalidEnvelopeException("invalid storage id length");
        }
        return storageIdLength;
    }

    private static boolean startsWithMagic(byte[] value) {
        return value.length >= MAGIC.length
                && Arrays.equals(value, 0, MAGIC.length, MAGIC, 0, MAGIC.length);
    }

    /**
     * Whether {@code value} starts with the envelope magic, so that {@link #decodeBuffer} would read it as an
     * envelope, well-formed or not. Does not mutate the buffer's position or limit.
     */
    public boolean hasMagic(ByteBuffer value) {
        return startsWithMagic(value);
    }

    private static boolean startsWithMagic(ByteBuffer value) {
        if (value == null || value.remaining() < MAGIC.length) {
            return false;
        }
        int position = value.position();
        for (int i = 0; i < MAGIC.length; i++) {
            if (value.get(position + i) != MAGIC[i]) {
                return false;
            }
        }
        return true;
    }

}
