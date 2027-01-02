/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.record;

import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.row.arrow.ArrowWriter;
import org.apache.fluss.row.arrow.ArrowWriterPool;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Covers the request-scoped WAL view used by the offset-only benchmark. */
class ArrowUpsertBatchTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testInPlaceWalAndRetry(boolean direct) throws Exception {
        ByteBuffer request = request(direct);
        DefaultKvRecordBatch batch = DefaultKvRecordBatch.pointToByteBuffer(request);
        assertThat(batch.isArrowUpsert()).isTrue();
        for (int attempt = 0; attempt < 2; attempt++) {
            try (ArrowUpsertBatch upserts = new ArrowUpsertBatch(batch)) {
                upserts.setChangeType(0, ChangeType.INSERT);
                upserts.setChangeType(1, ChangeType.UPDATE_AFTER);
                MemoryLogRecords wal = upserts.wal();
                assertThat(wal.getMemorySegment()).isSameAs(batch.getMemorySegment());
                assertThat(wal.getPosition())
                        .isEqualTo(
                                batch.getPosition()
                                        + DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE);
                DefaultLogRecordBatch log = (DefaultLogRecordBatch) wal.batches().iterator().next();
                log.setBaseLogOffset(41L);
                log.setCommitTimestamp(99L);
                log.ensureValid();
                assertThat(log.writerId()).isEqualTo(17L);
                assertThat(log.batchSequence()).isEqualTo(3);
                assertThat(log.lastLogOffset()).isEqualTo(42L);
                try (LogRecordReadContext context =
                                LogRecordReadContext.createArrowReadContext(
                                        DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                        CloseableIterator<LogRecord> records = log.records(context)) {
                    LogRecord insert = records.next();
                    assertThat(insert.getChangeType()).isEqualTo(ChangeType.INSERT);
                    assertThat(insert.getRow().getString(1).toString()).isEqualTo("first");
                    LogRecord update = records.next();
                    assertThat(update.getChangeType()).isEqualTo(ChangeType.UPDATE_AFTER);
                    assertThat(update.getRow().getString(1).toString()).isEqualTo("second");
                    assertThat(records.hasNext()).isFalse();
                }
            }
            batch.ensureValid();
        }
    }

    @Test
    void testCorruptInputRejectedBeforeMutation() throws Exception {
        ByteBuffer bytes = request(false);
        int last = bytes.limit() - 1;
        bytes.put(last, (byte) (bytes.get(last) ^ 1));
        DefaultKvRecordBatch batch = DefaultKvRecordBatch.pointToByteBuffer(bytes);
        assertThatThrownBy(() -> new ArrowUpsertBatch(batch))
                .isInstanceOf(CorruptMessageException.class);
    }

    private ByteBuffer request(boolean direct) throws Exception {
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                ArrowWriterPool pool = new ArrowWriterPool(allocator)) {
            KvRecordBatchBuilder builder =
                    KvRecordBatchBuilder.builder(
                            DEFAULT_SCHEMA_ID,
                            4096,
                            new UnmanagedPagedOutputView(64),
                            KvFormat.COMPACTED);
            try (ArrowWriter writer =
                    pool.getOrCreateWriter(
                            1L, DEFAULT_SCHEMA_ID, 4096, DATA1_ROW_TYPE, DEFAULT_COMPRESSION)) {
                writer.writeRow(row(1, "first"));
                writer.writeRow(row(1, "second"));
                builder.writeArrowBatch(writer);
            }
            builder.close();
            builder.setWriterState(17L, 3);
            ByteBuffer payload = builder.build().getByteBuf().nioBuffer();
            int size = payload.remaining() + 11;
            ByteBuffer buffer =
                    direct ? ByteBuffer.allocateDirect(size) : ByteBuffer.allocate(size);
            buffer.position(11);
            buffer.put(payload);
            buffer.position(11);
            return buffer;
        }
    }
}
