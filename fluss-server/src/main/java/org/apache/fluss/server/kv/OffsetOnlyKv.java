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

package org.apache.fluss.server.kv;

import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ArrowReadPlan;
import org.apache.fluss.record.ArrowUpsertBatch;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KeyRecordBatch;
import org.apache.fluss.record.KvRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.arrow.ArrowReader;
import org.apache.fluss.row.columnar.ColumnarRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Key;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.KvEntry;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.function.FunctionWithException;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.IOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.NO_SUPERSEDED_VERSION;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Benchmark-only state for full-row WAL upserts. The WAL holds the payload. A flushed key shadows
 * the lake (including a delete) until the installed position index covers its offset.
 */
final class OffsetOnlyKv {
    static final String OPTION = ArrowUpsertBatch.OFFSET_ONLY_OPTION;

    // PendingDeletes routes every superseded offset below the readable boundary to the lake.
    static final long IN_LAKE = -2L;

    private final TableInfo table;
    @Nullable private LogRecordReadContext keyContext;
    @Nullable private KeyEncoder keyEncoder;
    private final boolean supportsKeyOnlyDeletes;
    private final boolean acceptsArrowUpserts;
    private final KvPreWriteBuffer buffer;
    private final FunctionWithException<byte[], Boolean, IOException> lakeContains;

    @GuardedBy("this")
    private Map<Key, Version> versions = new LinkedHashMap<>();

    OffsetOnlyKv(
            TableInfo table,
            KvPreWriteBuffer buffer,
            FunctionWithException<byte[], Boolean, IOException> lakeContains) {
        this.table = table;
        this.acceptsArrowUpserts =
                Boolean.parseBoolean(
                        table.getCustomProperties().toMap().get(ArrowUpsertBatch.OPTION));
        this.supportsKeyOnlyDeletes =
                table.getRowType().getFields().stream()
                        .allMatch(
                                field ->
                                        field.getType().isNullable()
                                                || table.getPrimaryKeys()
                                                        .contains(field.getName()));
        this.buffer = buffer;
        this.lakeContains = lakeContains;
    }

    int schemaId() {
        return table.getSchemaId();
    }

    static byte[] encode(long offset) {
        byte[] value = new byte[Long.BYTES];
        KvValueLayout.TAGGED.writeValueTag(value, offset);
        return value;
    }

    long lookupVersionOffset(Key key) throws IOException {
        // The KV lock protects unflushed writes, including earlier mutations in this WAL batch.
        KvPreWriteBuffer.Value pending = buffer.get(key);
        if (pending != null) {
            byte[] value = pending.get();
            return value == null ? NO_SUPERSEDED_VERSION : KvValueLayout.TAGGED.readValueTag(value);
        }
        synchronized (this) {
            Version version = versions.get(key);
            if (version != null) {
                return version.deleted ? NO_SUPERSEDED_VERSION : version.offset;
            }
        }
        // Never hold the map lock while acquiring the snapshot lock. Cleanup runs in reverse order.
        return lakeContains.apply(key.get()) ? IN_LAKE : NO_SUPERSEDED_VERSION;
    }

    /** Called under the tablet write lock. The full payload stays compressed throughout. */
    MemoryLogRecords processArrowUpserts(
            ArrowUpsertBatch arrow,
            SchemaGetter schemaGetter,
            KvStateAccessor state,
            long firstOffset)
            throws IOException {
        checkArgument(acceptsArrowUpserts, "Unexpected Arrow KV batch.");
        if (keyContext == null) {
            int[] keys =
                    table.getPhysicalPrimaryKeys().stream()
                            .mapToInt(table.getRowType()::getFieldIndex)
                            .toArray();
            keyEncoder =
                    KeyEncoder.ofPrimaryKeyEncoder(
                            table.getRowType(),
                            table.getPhysicalPrimaryKeys(),
                            table.getTableConfig(),
                            table.isDefaultBucketKey());
            // As with remote log reads, the IPC input still contains every column.
            keyContext =
                    LogRecordReadContext.createReadContext(
                            table,
                            true,
                            LogRecordReadContext.SchemaResolution.TARGET,
                            Projection.of(keys),
                            schemaGetter,
                            null);
        }
        ArrowReadPlan plan = keyContext.getArrowReadPlan(schemaId());
        try {
            ArrowReader reader = arrow.loadKeys(plan);
            ColumnarRow row = reader.read(0);
            ProjectedRow projection = plan.createOutputRow();
            // Preserve input order so a repeated key sees earlier updates in this same batch.
            for (int i = 0; i < reader.getRowCount(); i++) {
                row.setRowId(i);
                Key key =
                        state.encodeKey(
                                keyEncoder.encodeKey(
                                        projection == null ? row : projection.replaceRow(row)),
                                null);
                long previous = lookupVersionOffset(key);
                long offset = firstOffset + i;
                if (previous == NO_SUPERSEDED_VERSION) {
                    arrow.setChangeType(i, ChangeType.INSERT);
                    state.insert(key, encode(offset), offset);
                } else {
                    arrow.setChangeType(i, ChangeType.UPDATE_AFTER);
                    state.update(key, encode(offset), offset, previous);
                }
            }
            return arrow.wal();
        } finally {
            plan.clear();
        }
    }

    void close() {
        if (keyContext != null) {
            keyContext.close();
            keyContext = null;
        }
    }

    BinaryRow deleteRow(Key key, KvRecordBatch.ReadContext context) {
        if (!supportsKeyOnlyDeletes) {
            throw new InvalidKvMutationException(
                    "Key-only deletes require nullable non-key columns in the offset-only benchmark.");
        }
        return KeyRecordBatch.create(Collections.singletonList(key.get()), table)
                .records(context)
                .iterator()
                .next()
                .getRow();
    }

    synchronized void flush(List<KvEntry> entries) {
        for (KvEntry entry : entries) {
            Key key = entry.getKey();
            // Reinserting keeps iteration in increasing WAL order, even for repeated keys.
            versions.remove(key);
            versions.put(
                    key, new Version(entry.getLogSequenceNumber(), entry.getValue().get() == null));
        }
    }

    synchronized void discardBefore(long readableOffset) {
        Iterator<Version> it = versions.values().iterator();
        while (it.hasNext() && it.next().offset < readableOffset) {
            it.remove();
        }
        // Release the initial load's much larger hash table after it has drained.
        if (versions.isEmpty()) {
            versions = new LinkedHashMap<>();
        }
    }

    synchronized int size() {
        return versions.size();
    }

    private static final class Version {
        private final long offset;
        private final boolean deleted;

        private Version(long offset, boolean deleted) {
            this.offset = offset;
            this.deleted = deleted;
        }
    }
}
