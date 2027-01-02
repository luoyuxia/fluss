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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.lake.batch.ArrowRecordBatch;
import org.apache.fluss.lake.batch.RecordBatch;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexBuffer;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.paimon.tiering.append.AppendOnlyArrowBatchHelper;
import org.apache.fluss.lake.paimon.utils.PaimonRowAsFlussRow;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.SupportsRecordBatchWrite;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ArrowBatchData;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.utils.IOUtils;

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.BucketedAppendCompactManager;
import org.apache.paimon.arrow.ArrowBundleRecords;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.RowDataRollingFileWriter;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.RawFileSplitRead;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.ExecutorThreadFactory;
import org.apache.paimon.utils.LongCounter;
import org.apache.paimon.utils.StatsCollectorFactories;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.apache.fluss.shaded.guava32.com.google.common.util.concurrent.Uninterruptibles.awaitTerminationUninterruptibly;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

/** Appends the live rows of one Fluss bucket and stages their physical positions. */
final class PaimonDeletionVectorWriter
        implements LakeWriter<PaimonWriteResult>, SupportsRecordBatchWrite {

    private final Catalog catalog;
    private final FileStoreTable table;
    private final WriterInitContext context;
    private final int bucket;
    private final boolean autoCompact;
    @Nullable private final BucketCompactionPlanner planner;
    private final KeyEncoder encoder;
    private final FlussRecordAsPaimonRow row;
    private final FlussPositionIndexStore store;
    private final PositionIndexBuffer index;

    private final Map<String, Long> maxDeletedPositions = new HashMap<>();
    @Nullable private Snapshot baseSnapshot;
    @Nullable private BucketedDvMaintainer deletes;
    @Nullable private DataWriter dataWriter;
    @Nullable private DataWriter rewriteWriter;
    @Nullable private CompactResult compacted;
    private boolean started;
    private boolean completed;
    private boolean closed;

    static PaimonDeletionVectorWriter open(
            PaimonCatalogProvider provider,
            WriterInitContext context,
            @Nullable BucketCompactionPlanner planner)
            throws IOException {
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
            return new PaimonDeletionVectorWriter(catalog, table, context, planner);
        } catch (Catalog.TableNotExistException e) {
            IOUtils.closeQuietly(catalog);
            throw new IOException("Missing Paimon table for " + context.tablePath(), e);
        } catch (RuntimeException | Error e) {
            IOUtils.closeQuietly(catalog);
            throw e;
        }
    }

    @VisibleForTesting
    PaimonDeletionVectorWriter(
            Catalog catalog,
            FileStoreTable table,
            WriterInitContext context,
            @Nullable BucketCompactionPlanner planner) {
        this.planner = planner;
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
        this.autoCompact = info.getTableConfig().isDataLakeAutoCompaction();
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
        loadDeletionVectors();
        long maxPosition = -1;
        while (positions.hasNext()) {
            long position = positions.nextLong();
            if (position < 0) {
                throw new IOException("Negative row position " + position + " for " + file);
            }
            deletes.notifyNewDeletion(file, position);
            maxPosition = Math.max(maxPosition, position);
        }
        // The single-writer benchmark trusts the registered positions unless compaction
        // already needs to read the data manifests.
        if (autoCompact) {
            maxDeletedPositions.merge(file, maxPosition, Math::max);
        }
    }

    private void loadDeletionVectors() {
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

    private List<DataFileMeta> restoreFilesForCompaction() throws IOException {
        if (context.baseSnapshotId() == EMPTY_LAKE) {
            return Collections.emptyList();
        }
        loadDeletionVectors();
        List<DataFileMeta> restored = new ArrayList<>();
        Iterator<ManifestEntry> entries =
                table.store()
                        .newScan()
                        .withSnapshot(checkNotNull(baseSnapshot))
                        .withBucket(bucket)
                        .readFileIterator();
        while (entries.hasNext()) {
            DataFileMeta file = entries.next().file();
            Long position = maxDeletedPositions.remove(file.fileName());
            if (position != null && position >= file.rowCount()) {
                throw new IOException(
                        "Invalid row position " + position + " for " + file.fileName());
            }
            restored.add(file);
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
        return restored;
    }

    private long deletedRowCount(String name) {
        DeletionVector vector =
                deletes == null ? null : deletes.deletionVectorOf(name).orElse(null);
        return vector == null ? 0 : vector.getCardinality();
    }

    private CompactResult compact(List<DataFileMeta> appended) throws IOException {
        List<DataFileMeta> restored = restoreFilesForCompaction();
        CoreOptions options = table.coreOptions();
        if (planner != null) {
            restored =
                    planner.plan(
                            context.tableBucket(),
                            options,
                            restored,
                            appended,
                            this::deletedRowCount);
            if (restored.isEmpty()) {
                return new CompactResult();
            }
        }
        // Use the same background executor as Paimon's batch writer.
        ExecutorService executor =
                Executors.newSingleThreadScheduledExecutor(
                        new ExecutorThreadFactory(
                                Thread.currentThread().getName() + "-compaction"));
        try (BucketedAppendCompactManager manager =
                new BucketedAppendCompactManager(
                        executor,
                        restored,
                        deletes,
                        options.compactionMinFileNum(),
                        options.targetFileSize(false),
                        options.compactionFileSize(false),
                        planner != null || options.forceRewriteAllFiles(),
                        inputs -> rewriteFiles(inputs, appended),
                        null)) {
            if (planner == null) {
                appended.forEach(manager::addNewFile);
            }
            // Force only the selected subset. The planner already considered fresh appends.
            manager.triggerCompaction(planner != null);
            // This split has one flush. Paimon clears the task future even on interruption.
            // Join before collecting it so abort can clean up the rewrite and its DV safely.
            executor.shutdown();
            awaitTerminationUninterruptibly(executor);
            return manager.getCompactionResult(true).orElseGet(CompactResult::new);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while collecting Paimon compaction.", e);
        } catch (ExecutionException e) {
            throw new IOException("Failed to compact Paimon data files.", e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }

    private List<DataFileMeta> rewriteFiles(List<DataFileMeta> inputs, List<DataFileMeta> appended)
            throws Exception {
        RawFileSplitRead read = ((AppendOnlyFileStore) table.store()).newRead();
        PaimonRowAsFlussRow keyRow = new PaimonRowAsFlussRow();
        rewriteWriter =
                new DataWriter(
                        table,
                        bucket,
                        new LongCounter(inputs.get(0).minSequenceNumber()),
                        FileSource.COMPACT,
                        appended.size());
        long expectedRows = 0;
        for (DataFileMeta file : inputs) {
            DeletionVector vector =
                    deletes == null ? null : deletes.deletionVectorOf(file.fileName()).orElse(null);
            long liveRows = file.rowCount() - (vector == null ? 0 : vector.getCardinality());
            checkState(liveRows >= 0, "Too many deleted rows in %s.", file.fileName());
            if (liveRows == 0) {
                continue;
            }
            expectedRows += liveRows;
            // Existing versions must precede log changes. A rewritten append replaces
            // its original position after all log changes, including a delete before a reinsert.
            long offset =
                    appended.contains(file) ? PositionIndexBuffer.REWRITTEN_APPEND_OFFSET : -1L;
            try (CloseableIterator<InternalRow> rows =
                    read.createReader(
                                    BinaryRow.EMPTY_ROW,
                                    bucket,
                                    Collections.singletonList(file),
                                    Collections.singletonMap(file.fileName(), () -> vector))
                            .toCloseableIterator()) {
                while (rows.hasNext()) {
                    InternalRow liveRow = rows.next();
                    rewriteWriter.append(
                            liveRow, encoder.encodeKey(keyRow.replaceRow(liveRow)), offset, index);
                }
            }
            checkState(
                    rewriteWriter.recordCount() == expectedRows,
                    "Unexpected live row count for %s.",
                    file.fileName());
        }
        rewriteWriter.close();
        return rewriteWriter.result();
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
                row.setFlussRecord(record);
                appendWriter(record.logOffset())
                        .append(row, encoder.encodeKey(record.getRow()), record.logOffset(), index);
                break;
            default:
                throw new IOException("Unsupported change type " + record.getChangeType());
        }
    }

    private DataWriter appendWriter(long firstOffset) {
        if (dataWriter == null) {
            // At most one row is emitted per offset. Start above previous rounds in this bucket.
            dataWriter =
                    new DataWriter(
                            table, bucket, new LongCounter(firstOffset), FileSource.APPEND, 0);
        }
        return dataWriter;
    }

    @Override
    public void write(RecordBatch batch) throws IOException {
        checkState(!completed && !closed, "Writer already finished.");
        checkArgument(batch instanceof ArrowRecordBatch, "Expected an Arrow batch.");
        started = true;
        writeChanges(((ArrowRecordBatch) batch).getArrowBatchData());
    }

    private void writeChanges(ArrowBatchData batch) throws IOException {
        ArrowBundleRecords records = AppendOnlyArrowBatchHelper.dataColumns(batch, table.rowType());
        PaimonRowAsFlussRow keyRow = new PaimonRowAsFlussRow();
        long targetRows = table.coreOptions().targetFileRowNum();
        int start = 0;
        int i = 0;
        for (InternalRow change : records) {
            long offset = batch.getBaseLogOffset() + i;
            byte[] key = encoder.encodeKey(keyRow.replaceRow(change));
            ChangeType type = batch.getChangeType(i);
            if (type == ChangeType.DELETE) {
                // Tombstones affect the index, but occupy no position in the Parquet file.
                appendRange(batch, records, start, i);
                index.add(key, offset, -1, -1);
                start = i + 1;
            } else if (type == ChangeType.INSERT || type == ChangeType.UPDATE_AFTER) {
                DataWriter writer = appendWriter(offset);
                long position = writer.rowsInCurrentFile() + i - start;
                index.add(key, offset, writer.currentFileId(), position);
                // Paimon rolls only after a bundle. Split it at the configured row limit.
                if (position + 1 == targetRows) {
                    appendRange(batch, records, start, i + 1);
                    start = i + 1;
                }
            } else {
                throw new IOException("Unexpected change type in filtered Arrow batch: " + type);
            }
            i++;
        }
        appendRange(batch, records, start, i);
    }

    private void appendRange(ArrowBatchData batch, ArrowBundleRecords records, int start, int end)
            throws IOException {
        if (start == end) {
            return;
        }
        DataWriter writer = checkNotNull(dataWriter);
        if (start == 0 && end == batch.getRecordCount()) {
            writer.writeBundle(records);
        } else {
            try (ArrowBatchData slice = batch.slice(start, end - start)) {
                writer.writeBundle(AppendOnlyArrowBatchHelper.dataColumns(slice, table.rowType()));
            }
        }
    }

    @Override
    public PaimonWriteResult complete() throws IOException {
        checkState(!completed && !closed, "Writer already finished.");
        List<DataFileMeta> appended = Collections.emptyList();
        if (dataWriter != null) {
            dataWriter.close();
            appended = dataWriter.result();
        }
        compacted = started && autoCompact ? compact(appended) : new CompactResult();
        if (Thread.currentThread().isInterrupted()) {
            throw new IOException("Interrupted while completing Paimon write.");
        }

        List<DataFileMeta> files = new ArrayList<>();
        List<DataFileMeta> removed = new ArrayList<>(compacted.before());
        // Compaction outputs follow the appended files in the buffer. A rewritten input
        // leaves a gap so that spilled positions can keep their original local IDs.
        int fileCount = Math.addExact(appended.size(), compacted.after().size());
        long firstFileId = context.reserveFileIds(fileCount);
        StagedBucketDelta staged;
        try (StagedBucketWriter writer =
                store.stageBucket(context.tableBucket(), context.baseSnapshotId(), firstFileId)) {
            for (int i = 0; i < appended.size(); i++) {
                DataFileMeta file = appended.get(i);
                if (removed.remove(file)) {
                    // This new file was consumed before commit. Only publish its replacement.
                    index.markFileRewritten(i);
                    file.collectFiles(
                                    table.store()
                                            .pathFactory()
                                            .createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket))
                            .forEach(table.fileIO()::deleteQuietly);
                    continue;
                }
                writer.addFile(i, file.fileName());
                files.add(file);
            }
            for (int i = 0; i < compacted.after().size(); i++) {
                DataFileMeta file = compacted.after().get(i);
                writer.addFile(appended.size() + i, file.fileName());
                files.add(file);
            }
            for (DataFileMeta file : removed) {
                writer.removeFile(file.fileName());
            }
            index.writeTo(writer);
            staged = writer.finish();
        }

        try {
            // A separate CompactIncrement would expose a second snapshot without its own
            // Fluss index registration. Publish the entire replacement in one DataIncrement.
            DataIncrement increment = new DataIncrement(files, removed, Collections.emptyList());
            if (compacted.deletionFile() != null) {
                // The native task already removed rewritten files' vectors and persisted the rest.
                compacted.deletionFile().getOrCompute().ifPresent(increment.newIndexFiles()::add);
            } else if (deletes != null) {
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
            if (!completed) {
                if (compacted != null && compacted.deletionFile() != null) {
                    IOUtils.closeQuietly(compacted.deletionFile()::clean, "Paimon deletion file");
                }
                if (dataWriter != null) {
                    IOUtils.closeQuietly(dataWriter::abort, "Paimon append writer");
                }
                if (rewriteWriter != null) {
                    IOUtils.closeQuietly(rewriteWriter::abort, "Paimon rewrite writer");
                }
            }
        } finally {
            index.close();
            IOUtils.closeQuietly(catalog);
        }
    }

    /** Uses Paimon's physical file boundaries directly, without an intermediate row buffer. */
    private static final class DataWriter extends RowDataRollingFileWriter {

        private final int firstFileId;
        private long rowsInClosedFiles;

        private DataWriter(
                FileStoreTable table,
                int bucket,
                LongCounter sequence,
                FileSource source,
                int firstFileId) {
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
                    source,
                    table.coreOptions().asyncFileWrite(),
                    table.coreOptions().statsDenseStore(),
                    null,
                    null,
                    source == FileSource.COMPACT
                            ? Long.MAX_VALUE
                            : table.coreOptions().targetFileRowNum());
            this.firstFileId = firstFileId;
        }

        private void append(InternalRow row, byte[] key, long offset, PositionIndexBuffer index)
                throws IOException {
            int fileId = currentFileId();
            long position = rowsInCurrentFile();
            write(row);
            index.add(key, offset, fileId, position);
        }

        private int currentFileId() {
            return firstFileId + results.size();
        }

        private long rowsInCurrentFile() {
            return recordCount() - rowsInClosedFiles;
        }

        @Override
        protected void onCurrentWriterClosed() {
            rowsInClosedFiles += results.get(results.size() - 1).rowCount();
            checkState(rowsInClosedFiles == recordCount(), "Paimon file row count mismatch.");
        }
    }
}
