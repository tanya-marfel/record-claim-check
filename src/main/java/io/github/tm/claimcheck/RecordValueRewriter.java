/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tm.claimcheck;

import java.nio.ByteBuffer;
import java.util.Map;

import io.kroxylicious.kafka.common.header.Header;
import io.kroxylicious.kafka.common.record.internal.MemoryRecords;
import io.kroxylicious.kafka.common.record.internal.Record;
import io.kroxylicious.kafka.common.record.internal.RecordBatch;
import io.kroxylicious.kafka.transform.RecordStream;
import io.kroxylicious.kafka.transform.RecordTransform;
import io.kroxylicious.proxy.filter.FilterContext;

/**
 * Rewrites selected record values inside {@link MemoryRecords} via Kroxylicious {@link RecordStream}
 * while preserving record keys, headers, timestamps, offsets, batch structure, compression,
 * control batches, and idempotent/transactional producer metadata.
 */
final class RecordValueRewriter {

    private static final int MIN_BUFFER_CAPACITY = 1024;

    private RecordValueRewriter() {
    }

    static MemoryRecords replaceValues(
            MemoryRecords original,
            Map<Integer, byte[]> replacementsByIndex,
            long estimatedBytes,
            FilterContext context
    ) {
        int capacity = (int) Math.min(Integer.MAX_VALUE, Math.max(MIN_BUFFER_CAPACITY, estimatedBytes));
        return RecordStream.ofRecordsWithIndex(original).toMemoryRecords(
                context.createByteBufferOutputStream(capacity),
                new ValueReplacingTransform(replacementsByIndex)
        );
    }

    private static final class ValueReplacingTransform implements RecordTransform<Integer> {

        private final Map<Integer, byte[]> replacements;
        private byte currentBatchMagic;
        private ByteBuffer currentReplacement;

        private ValueReplacingTransform(Map<Integer, byte[]> replacements) {
            this.replacements = replacements;
        }

        @Override
        public void initBatch(RecordBatch batch) {
            this.currentBatchMagic = batch.magic();
        }

        @Override
        public void init(Integer recordIndex, Record record) {
            byte[] bytes = recordIndex != null ? replacements.get(recordIndex) : null;
            this.currentReplacement = bytes != null ? ByteBuffer.wrap(bytes) : null;
        }

        @Override
        public void resetAfterTransform(Integer recordIndex, Record record) {
            this.currentReplacement = null;
        }

        @Override
        public long transformOffset(Record record) {
            return record.offset();
        }

        @Override
        public long transformTimestamp(Record record) {
            return record.timestamp();
        }

        @Override
        public ByteBuffer transformKey(Record record) {
            return record.key();
        }

        @Override
        public ByteBuffer transformValue(Record record) {
            return currentReplacement != null ? currentReplacement.duplicate() : record.value();
        }

        @Override
        public Header[] transformHeaders(Record record) {
            return currentBatchMagic >= RecordBatch.MAGIC_VALUE_V2 ? record.headers() : null;
        }
    }
}
