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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.utils.crc.Crc32C;

import static org.apache.fluss.record.DefaultKvRecordBatch.RECORD_BATCH_HEADER_SIZE;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Writable WAL view inside an offset-only benchmark request.
 *
 * <p>The client sends [KV header][reserved WAL header][one byte per row][Arrow IPC]. The leader
 * fills the reserved region and appends synchronously before releasing the request. The primary key
 * projection and the WAL share the same compressed IPC payload.
 */
@Internal
public final class ArrowUpsertBatch implements AutoCloseable {
    /** Experimental table options for offset-only state and client-side encoding. */
    public static final String OFFSET_ONLY_OPTION = "benchmark.paimon.offset-only";

    public static final String OPTION = "benchmark.paimon.client-arrow";
    private static final byte MAGIC = LOG_MAGIC_VALUE_V0;
    private static final int HEADER = recordBatchHeaderSize(MAGIC);

    private final MemorySegment segment;
    private final int start;
    private final int length;
    private final int count;

    /** Creates a request-scoped WAL view. Caller must close it after the synchronous append. */
    public ArrowUpsertBatch(DefaultKvRecordBatch batch) {
        segment = batch.getMemorySegment();
        start = batch.getPosition() + RECORD_BATCH_HEADER_SIZE;
        length = batch.sizeInBytes() - RECORD_BATCH_HEADER_SIZE;
        count = batch.getRecordCount();
        checkArgument(
                batch.isArrowUpsert()
                        && !batch.hasMutationType()
                        && count > 0
                        && length > HEADER
                        && count < length - HEADER
                        && length <= segment.size() - start
                        && !segment.wrap(start, length).isReadOnly(),
                "Invalid Arrow upsert batch.");
        batch.ensureValid();
        segment.putInt(start + LogRecordBatchFormat.LENGTH_OFFSET, length - LOG_OVERHEAD);
        segment.put(start + LogRecordBatchFormat.MAGIC_OFFSET, MAGIC);
        segment.putShort(start + LogRecordBatchFormat.schemaIdOffset(MAGIC), batch.schemaId());
        segment.put(start + LogRecordBatchFormat.attributeOffset(MAGIC), (byte) 0);
        segment.putInt(start + LogRecordBatchFormat.lastOffsetDeltaOffset(MAGIC), count - 1);
        segment.putLong(start + LogRecordBatchFormat.writeClientIdOffset(MAGIC), batch.writerId());
        segment.putInt(
                start + LogRecordBatchFormat.batchSequenceOffset(MAGIC), batch.batchSequence());
        segment.putInt(start + LogRecordBatchFormat.recordsCountOffset(MAGIC), count);
    }

    static int reservedBytes(int count) {
        return Math.addExact(HEADER, count);
    }

    /** Loads only the vectors required by the supplied key projection. */
    public ArrowReader loadKeys(ArrowReadPlan plan) {
        int prefix = reservedBytes(count);
        ArrowReader reader = plan.load(segment, start + prefix, length - prefix);
        checkArgument(reader.getRowCount() == count, "Arrow KV row count mismatch.");
        return reader;
    }

    /** Records the leader's decision at the original row position. */
    public void setChangeType(int row, ChangeType type) {
        checkArgument(row >= 0 && row < count, "Invalid Arrow upsert position.");
        segment.put(start + HEADER + row, type.toByteValue());
    }

    /** Returns the final WAL view over the RPC buffer, valid until close. */
    public MemoryLogRecords wal() {
        int offset = LogRecordBatchFormat.schemaIdOffset(MAGIC);
        long crc = Crc32C.compute(segment.wrap(start, length), offset, length - offset);
        segment.putInt(start + LogRecordBatchFormat.crcOffset(MAGIC), (int) crc);
        return MemoryLogRecords.pointToMemory(segment, start, length);
    }

    @Override
    public void close() {
        // Restore the reserved bytes for retry, including the offset and timestamp set by
        // LogTablet.
        segment.put(start, new byte[reservedBytes(count)]);
    }
}
