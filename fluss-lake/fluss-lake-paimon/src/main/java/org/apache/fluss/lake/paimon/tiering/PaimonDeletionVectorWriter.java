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

package org.apache.fluss.lake.paimon.tiering;

import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexBuffer;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.utils.IOUtils;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.RowDataRollingFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.utils.LongCounter;
import org.apache.paimon.utils.StatsCollectorFactories;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

/** Appends the live rows of one Fluss bucket and stages their physical positions. */
final class PaimonDeletionVectorWriter implements LakeWriter<PaimonWriteResult> {

    private final Catalog catalog;
    private final FileStoreTable table;
    private final WriterInitContext context;
    private final int bucket;
    private final KeyEncoder encoder;
    private final FlussRecordAsPaimonRow row;
    private final PositionIndexStore store;
    private final PositionIndexBuffer index;

    private final Map<String, Long> maxDeletedPositions = new HashMap<>();
    @Nullable private Snapshot baseSnapshot;
    @Nullable private BucketedDvMaintainer deletes;
    @Nullable private DataWriter dataWriter;
    private boolean started;
    private boolean completed;
    private boolean closed;

    static PaimonDeletionVectorWriter open(
            PaimonCatalogProvider provider, WriterInitContext context) throws IOException {
        Catalog catalog = provider.get();
        try {
            TableInfo info = context.tableInfo();
            FileStoreTable table =
                    (FileStoreTable)
                            catalog.getTable(
                                    toPaimon(
                                            info.getLakeTablePath(),
                                            info.getTableConfig()
                                                    .getDataLakeBranch()
                                                    .orElse(null)));
            return new PaimonDeletionVectorWriter(catalog, table, context);
        } catch (Catalog.TableNotExistException e) {
            IOUtils.closeQuietly(catalog);
            throw new IOException("Missing Paimon table for " + context.tablePath(), e);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(catalog);
            throw e;
        }
    }

    private PaimonDeletionVectorWriter(
            Catalog catalog, FileStoreTable table, WriterInitContext context) {
        TableInfo info = context.tableInfo();
        checkArgument(
                info.hasPrimaryKey()
                        && !info.isPartitioned()
                        && table.partitionKeys().isEmpty()
                        && table.primaryKeys().isEmpty()
                        && table.bucketMode() == BucketMode.HASH_FIXED
                        && table.coreOptions().bucket() == context.bucketCount()
                        && table.schema().bucketKeys().equals(info.getBucketKeys())
                        && table.coreOptions().deletionVectorsEnabled(),
                "Expected a non-partitioned Paimon append table with deletion vectors and the Fluss bucket layout for %s.",
                context.tablePath());
        this.catalog = catalog;
        this.table = table;
        this.context = context;
        this.bucket = context.tableBucket().getBucket();
        this.encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        info.getRowType(),
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey());
        this.row = new FlussRecordAsPaimonRow(bucket, table.rowType());
        File tmpDir = PositionIndexBuffer.tempDirectory(context);
        this.store =
                new FlussPositionIndexStore(
                        checkNotNull(
                                context.positionIndexDir(), "Missing position index directory."),
                        tmpDir);
        this.index = new PositionIndexBuffer(PositionIndexBuffer.memoryPool(context), tmpDir);
    }

    @Override
    public void writePositionDeletes(String file, PrimitiveIterator.OfLong positions)
            throws IOException {
        checkState(!started && !completed && !closed, "Position deletes must precede log records.");
        if (!positions.hasNext()) {
            return;
        }
        if (deletes == null) {
            baseSnapshot = loadBaseSnapshot();
            IndexFileHandler handler = table.store().newIndexFileHandler();
            deletes =
                    BucketedDvMaintainer.factory(handler)
                            .create(
                                    BinaryRow.EMPTY_ROW,
                                    bucket,
                                    handler.scan(
                                            baseSnapshot,
                                            DELETION_VECTORS_INDEX,
                                            BinaryRow.EMPTY_ROW,
                                            bucket));
        }
        long maxPosition = -1;
        while (positions.hasNext()) {
            long position = positions.nextLong();
            if (position < 0) {
                throw new IOException("Negative row position " + position + " for " + file);
            }
            deletes.notifyNewDeletion(file, position);
            maxPosition = Math.max(maxPosition, position);
        }
        maxDeletedPositions.merge(file, maxPosition, Math::max);
    }

    private Snapshot loadBaseSnapshot() {
        long base = context.baseSnapshotId();
        if (base == EMPTY_LAKE) {
            throw new TableNoLongerTierableException(
                    "Cannot apply position deletes to an empty lake.", base);
        }
        try {
            return table.snapshotManager().tryGetSnapshot(base);
        } catch (FileNotFoundException e) {
            throw new TableNoLongerTierableException("Missing Paimon snapshot " + base, base);
        }
    }

    // Push the affected names into the manifest reader, so a sparse update does not materialize
    // the metadata of every file in the bucket. Only the largest position per file needs checking.
    private void validatePositionDeletes() throws IOException {
        for (SimpleFileEntry file :
                table.store()
                        .newScan()
                        .withSnapshot(checkNotNull(baseSnapshot))
                        .withBucket(bucket)
                        .withDataFileNameFilter(maxDeletedPositions::containsKey)
                        .readSimpleEntries()) {
            long position = maxDeletedPositions.remove(file.fileName());
            if (position >= file.rowCount()) {
                throw new IOException(
                        "Invalid row position " + position + " for " + file.fileName());
            }
        }
        if (!maxDeletedPositions.isEmpty()) {
            throw new TableNoLongerTierableException(
                    String.format(
                            "File %s is missing from bucket %s of snapshot %s.",
                            maxDeletedPositions.keySet().iterator().next(),
                            context.tableBucket(),
                            context.baseSnapshotId()),
                    context.baseSnapshotId());
        }
    }

    @Override
    public void write(LogRecord record) throws IOException {
        checkState(!completed && !closed, "Writer already finished.");
        started = true;
        switch (record.getChangeType()) {
            case UPDATE_BEFORE:
                return;
            case DELETE:
                index.add(encoder.encodeKey(record.getRow()), record.logOffset(), -1, -1);
                return;
            case INSERT:
            case UPDATE_AFTER:
                if (dataWriter == null) {
                    // At most one row is emitted per log offset, so this round's sequence
                    // numbers start above those of every previous round in this bucket.
                    dataWriter = new DataWriter(table, bucket, new LongCounter(record.logOffset()));
                }
                row.setFlussRecord(record);
                dataWriter.append(
                        row, encoder.encodeKey(record.getRow()), record.logOffset(), index);
                break;
            default:
                throw new IOException("Unsupported change type " + record.getChangeType());
        }
    }

    @Override
    public PaimonWriteResult complete() throws IOException {
        checkState(!completed && !closed, "Writer already finished.");
        if (deletes != null) {
            validatePositionDeletes();
        }
        List<DataFileMeta> files = Collections.emptyList();
        if (dataWriter != null) {
            dataWriter.close();
            files = dataWriter.result();
        }

        StagedBucketDelta staged;
        try (StagedBucketWriter writer =
                store.stageBucket(context.tableBucket(), context.baseSnapshotId())) {
            for (int i = 0; i < files.size(); i++) {
                writer.addFile(i, files.get(i).fileName());
            }
            index.writeTo(writer);
            staged = writer.finish();
        }

        try {
            DataIncrement increment =
                    new DataIncrement(files, Collections.emptyList(), Collections.emptyList());
            if (deletes != null) {
                // Paimon replaces the bucket's DV index with this complete set of bitmaps.
                deletes.writeDeletionVectorsIndex().ifPresent(increment.newIndexFiles()::add);
            }
            // A delete-only round still carries the index tombstones and possibly a new DV.
            CommitMessage message =
                    new CommitMessageImpl(
                            BinaryRow.EMPTY_ROW,
                            bucket,
                            context.bucketCount(),
                            increment,
                            CompactIncrement.emptyIncrement());
            PaimonWriteResult result =
                    new PaimonWriteResult(Collections.singletonList(message), staged);
            completed = true;
            return result;
        } catch (RuntimeException | Error e) {
            try {
                store.deleteStaged(staged);
            } catch (IOException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (!completed && dataWriter != null) {
                dataWriter.abort();
            }
        } finally {
            index.close();
            IOUtils.closeQuietly(catalog);
        }
    }

    /** Uses Paimon's physical file boundaries directly, without an intermediate row buffer. */
    private static final class DataWriter extends RowDataRollingFileWriter {

        private long rowsInClosedFiles;

        private DataWriter(FileStoreTable table, int bucket, LongCounter sequence) {
            super(
                    table.fileIO(),
                    table.schema().id(),
                    FileFormat.fileFormat(table.coreOptions()),
                    table.coreOptions().targetFileSize(false),
                    table.rowType(),
                    table.store()
                            .pathFactory()
                            .createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket),
                    () -> sequence,
                    table.coreOptions().fileCompression(),
                    new StatsCollectorFactories(table.coreOptions())
                            .statsCollectors(table.rowType().getFieldNames()),
                    table.coreOptions().indexColumnsOptions(),
                    FileSource.APPEND,
                    table.coreOptions().asyncFileWrite(),
                    table.coreOptions().statsDenseStore(),
                    null,
                    null,
                    table.coreOptions().targetFileRowNum());
        }

        private void append(
                FlussRecordAsPaimonRow row, byte[] key, long offset, PositionIndexBuffer index)
                throws IOException {
            // The write may close this file. Its ordinal in the final result is the local file ID.
            int fileId = results.size();
            long position = recordCount() - rowsInClosedFiles;
            write(row);
            index.add(key, offset, fileId, position);
        }

        @Override
        protected void onCurrentWriterClosed() {
            rowsInClosedFiles += results.get(results.size() - 1).rowCount();
            checkState(rowsInClosedFiles == recordCount(), "Paimon file row count mismatch.");
        }
    }
}
