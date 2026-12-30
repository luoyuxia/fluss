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

import org.apache.fluss.client.tiering.TableBucketWriteResult;
import org.apache.fluss.client.tiering.TieringCommitterInitContext;
import org.apache.fluss.client.tiering.TieringWriterInitContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.flink.tiering.source.TableBucketWriteResultSerializer;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.GenericRecord;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.utils.CloseableIterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY;
import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration.EMPTY_LAKE;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimonSchema;
import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.ChangeType.UPDATE_AFTER;
import static org.apache.fluss.record.ChangeType.UPDATE_BEFORE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the Paimon files and Fluss index produced for a single tiering split. */
class PaimonDeletionVectorWriterTest {
    private final TablePath path = TablePath.of("db", "dv");
    private final TableBucket bucket = new TableBucket(1L, 1);

    @TempDir private File tempDir;
    private FsPath indexDir;
    private TableInfo info;
    private PaimonLakeTieringFactory factory;
    private Catalog catalog;
    private FileStoreTable table;

    @BeforeEach
    void setUp() throws Exception {
        Configuration config = new Configuration();
        config.setString("warehouse", new File(tempDir, "warehouse").toString());
        factory = new PaimonLakeTieringFactory(config);
        indexDir = new FsPath(new File(tempDir, "index").toURI());
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("v", DataTypes.INT())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(2, "id")
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .customProperty("paimon.target-file-row-num", "2")
                        .build();
        info = TableInfo.of(path, 1L, 1, descriptor, tempDir.toString(), 0, 0);
        catalog = new PaimonCatalogProvider(config).get();
        catalog.createDatabase(path.getDatabaseName(), true);
        catalog.createTable(toPaimon(path), toPaimonSchema(descriptor), false);
        table = (FileStoreTable) catalog.getTable(toPaimon(path));
    }

    @AfterEach
    void tearDown() throws Exception {
        catalog.close();
    }

    @Test
    void testPublishedPositionsAfterFileRoll() throws Exception {
        TableBucketWriteResult<PaimonWriteResult> result;
        try (LakeWriter<PaimonWriteResult> writer = newWriter(EMPTY_LAKE)) {
            writer.write(record(0, DELETE, 3));
            writer.write(record(1, INSERT, 2));
            writer.write(record(2, UPDATE_BEFORE, 1));
            writer.write(record(3, UPDATE_AFTER, 1));
            writer.write(record(4, INSERT, 3));
            result = roundTrip(writer.complete(), EMPTY_LAKE, 5);
        }
        List<DataFileMeta> files = increment(result.writeResult()).newFiles();
        assertThat(files).extracting(DataFileMeta::rowCount).containsExactly(2L, 1L);
        StagedBucketDelta staged = result.positionIndexDelta();
        assertThat(staged.getBucket()).isEqualTo(bucket);
        assertThat(staged.getBaseSnapshotId()).isEqualTo(EMPTY_LAKE);
        assertThat(staged.getFiles())
                .containsEntry(0L, files.get(0).fileName())
                .containsEntry(1L, files.get(1).fileName());

        FlussPositionIndexStore store = new FlussPositionIndexStore(indexDir);
        TestingRegisteredIndexDeltas history = new TestingRegisteredIndexDeltas(store);
        RegisteredIndexDelta delta = history.append(history.writeDelta(staged));
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        info.getRowType(),
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey());
        try (LocalBucketDelta local = store.downloadBucket(delta, bucket, tempDir);
                Options options = new Options();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions reads = new ReadOptions()) {
            reader.open(local.getLocalSsts().get(0));
            try (SstFileReaderIterator it = reader.newIterator(reads)) {
                assertPosition(it, encoder, 1, new FilePos(0, 1));
                assertPosition(it, encoder, 2, new FilePos(0, 0));
                assertPosition(it, encoder, 3, new FilePos(1, 0));
            }
        }
    }

    @Test
    void testDeleteOnlyRoundsAccumulateDeletes() throws Exception {
        PaimonWriteResult initial = insertThreeRows();
        List<DataFileMeta> files = increment(initial).newFiles();
        String first = files.get(0).fileName();
        String second = files.get(1).fileName();
        long base = commit(initial, 3);
        PaimonWriteResult deleted = delete(base, first, 1, 2, 3);
        assertThat(increment(deleted).newFiles()).isEmpty();
        assertThat(deleted.stagedBucket().getFiles()).isEmpty();
        assertThat(deleted.stagedBucket().getSsts()).hasSize(1);
        assertThat(deleted.stagedBucket().getBaseSnapshotId()).isEqualTo(base);

        PaimonWriteResult next = delete(commit(deleted, 4), second, 0, 3, 4);
        Map<String, DeletionVector> vectors =
                table.store()
                        .newIndexFileHandler()
                        .readAllDeletionVectors(
                                BinaryRow.EMPTY_ROW,
                                bucket.getBucket(),
                                increment(next).newIndexFiles());
        assertThat(vectors.get(first).isDeleted(0)).isFalse();
        assertThat(vectors.get(first).isDeleted(1)).isTrue();
        assertThat(vectors.get(second).isDeleted(0)).isTrue();

        // Delete the remaining row of the first file without losing either prior deletion.
        long nextSnapshot = commit(next, 5);
        commit(delete(nextSnapshot, first, 0, 1, 5), 6);
        try (CloseableIterator<InternalRow> rows =
                table.newRead()
                        .createReader(table.newReadBuilder().newScan().plan())
                        .toCloseableIterator()) {
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @Test
    void testOffsetsOnlyCommitAndRegistration() throws Exception {
        long base = commit(insertThreeRows(), 3);
        CommitContext context = commitContext(base, 4);
        try (LakeCommitter<PaimonWriteResult, PaimonCommittable> committer = newCommitter()) {
            LakeCommitResult result =
                    committer.commit(committer.toCommittable(Collections.emptyList()), context);
            assertThat(result.committedIsReadable()).isTrue();
            assertThat(result.getCommittedSnapshotId()).isEqualTo(base + 1);
        }

        // Simulate the lake commit succeeding before Fluss has registered the new offset.
        try (LakeCommitter<PaimonWriteResult, PaimonCommittable> committer = newCommitter()) {
            CommittedLakeSnapshot missing = committer.getMissingLakeSnapshot(base);
            assertThat(missing.getLakeSnapshotId()).isEqualTo(base + 1);
            assertThat(missing.getSnapshotProperties())
                    .containsAllEntriesOf(context.snapshotProperties());
            assertThat(committer.getMissingLakeSnapshot(missing.getLakeSnapshotId())).isNull();
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committer.toCommittable(Collections.emptyList()),
                                            context))
                    .isInstanceOf(LakeBaseChangedException.class);
            assertThat(table.latestSnapshot().get().id()).isEqualTo(missing.getLakeSnapshotId());
        }
    }

    @Test
    void testRejectIncompleteIndexMetadata() throws Exception {
        try (LakeCommitter<PaimonWriteResult, PaimonCommittable> committer = newCommitter()) {
            CommitContext context =
                    new CommitContext(
                            Collections.singletonMap(
                                    FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, "3.offsets"),
                            Collections.singletonMap(bucket, 3L),
                            EMPTY_LAKE);
            assertThatThrownBy(
                            () ->
                                    committer.commit(
                                            committer.toCommittable(Collections.emptyList()),
                                            context))
                    .isInstanceOf(LakeCommitRejectedException.class);
            assertThat(table.latestSnapshot()).isEmpty();
        }
    }

    @Test
    void testInvalidPositionDeletes() throws Exception {
        PaimonWriteResult initial = insertThreeRows();
        long base = commit(initial, 3);
        try (LakeWriter<PaimonWriteResult> writer = newWriter(base)) {
            writer.writePositionDeletes("missing.parquet", LongStream.of(0).iterator());
            assertThatThrownBy(writer::complete).isInstanceOf(TableNoLongerTierableException.class);
        }
        try (LakeWriter<PaimonWriteResult> writer = newWriter(base)) {
            String file = increment(initial).newFiles().get(0).fileName();
            writer.writePositionDeletes(file, LongStream.of(2, 0).iterator());
            assertThatThrownBy(writer::complete)
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Invalid row position 2");
        }
    }

    private PaimonWriteResult insertThreeRows() throws IOException {
        try (LakeWriter<PaimonWriteResult> writer = newWriter(EMPTY_LAKE)) {
            for (int id = 1; id <= 3; id++) {
                writer.write(record(id - 1, INSERT, id));
            }
            return writer.complete();
        }
    }

    private PaimonWriteResult delete(long base, String file, long position, int id, long offset)
            throws IOException {
        try (LakeWriter<PaimonWriteResult> writer = newWriter(base)) {
            writer.writePositionDeletes(file, LongStream.of(position).iterator());
            writer.write(record(offset, DELETE, id));
            return roundTrip(writer.complete(), base, offset + 1).writeResult();
        }
    }

    private LakeCommitter<PaimonWriteResult, PaimonCommittable> newCommitter() throws IOException {
        return factory.createLakeCommitter(
                new TieringCommitterInitContext(
                        path, info, new Configuration(), new Configuration()));
    }

    private CommitContext commitContext(long base, long offset) {
        Map<String, String> properties = new HashMap<>();
        properties.put(FLUSS_LAKE_SNAP_BUCKET_OFFSET_PROPERTY, offset + ".offsets");
        properties.put(
                FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY, offset + ".manifest");
        return new CommitContext(properties, Collections.singletonMap(bucket, offset), base);
    }

    private long commit(PaimonWriteResult result, long offset) throws Exception {
        try (LakeCommitter<PaimonWriteResult, PaimonCommittable> committer = newCommitter()) {
            LakeCommitResult committed =
                    committer.commit(
                            committer.toCommittable(Collections.singletonList(result)),
                            commitContext(result.stagedBucket().getBaseSnapshotId(), offset));
            assertThat(committed.committedIsReadable()).isTrue();
            assertThat(committed.getCommittedSnapshotId())
                    .isEqualTo(table.latestSnapshot().get().id());
            return committed.getCommittedSnapshotId();
        }
    }

    private TableBucketWriteResult<PaimonWriteResult> roundTrip(
            PaimonWriteResult result, long base, long endOffset) throws IOException {
        TableBucketWriteResultSerializer<PaimonWriteResult> serializer =
                new TableBucketWriteResultSerializer<>(factory.getWriteResultSerializer());
        TableBucketWriteResult<PaimonWriteResult> split =
                new TableBucketWriteResult<>(
                        path, bucket, null, result, endOffset, 0, 1, null, base);
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(split));
    }

    private LakeWriter<PaimonWriteResult> newWriter(long base) throws IOException {
        return factory.createLakeWriter(
                new TieringWriterInitContext(
                        path,
                        bucket,
                        null,
                        info,
                        0,
                        0,
                        null,
                        new String[] {tempDir.toString()},
                        base,
                        indexDir,
                        null));
    }

    private DataIncrement increment(PaimonWriteResult result) {
        CommitMessageImpl message = (CommitMessageImpl) result.commitMessages().get(0);
        assertThat(message.bucket()).isEqualTo(bucket.getBucket());
        return message.newFilesIncrement();
    }

    private static void assertPosition(
            SstFileReaderIterator it, KeyEncoder encoder, int id, FilePos expected) {
        byte[] key = encoder.encodeKey(GenericRow.of(id, 0));
        it.seek(key);
        assertThat(it.isValid()).isTrue();
        assertThat(it.key()).isEqualTo(key);
        assertThat(FilePos.decode(it.value())).isEqualTo(expected);
    }

    private static GenericRecord record(long offset, ChangeType change, int id) {
        return new GenericRecord(offset, 0, change, GenericRow.of(id, (int) offset));
    }
}
