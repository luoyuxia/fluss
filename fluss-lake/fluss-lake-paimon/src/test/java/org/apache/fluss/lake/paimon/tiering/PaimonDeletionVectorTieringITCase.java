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

import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.BucketCalculator;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.paimon.testutils.FlinkPaimonTieringTestBase;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.server.kv.KvTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.server.zk.data.lake.LakeTable.LakeSnapshotMetadata;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.utils.ByteArrayWrapper;
import org.apache.fluss.utils.FlussPaths;
import org.apache.fluss.utils.types.Tuple2;

import io.github.fluss_contrib.rocksdb.IngestExternalFileOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.RocksDB;
import org.apache.flink.core.execution.JobClient;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.fluss.lake.committer.LakeCommitter.FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY;
import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** End-to-end checks for Fluss primary keys tiered to bucketed Paimon append tables. */
class PaimonDeletionVectorTieringITCase extends FlinkPaimonTieringTestBase {

    @RegisterExtension
    static final FlussClusterExtension CLUSTER =
            FlussClusterExtension.builder()
                    .setClusterConf(initConfig())
                    .setNumOfTabletServers(3)
                    .build();

    @TempDir private File tempDir;
    private final TablePath path = new TestTableNames().tablePath(DEFAULT_DB, "fluss_dv");
    private TableInfo info;
    private FileStoreTable lake;
    private BucketCalculator buckets;
    private JobClient job;

    @BeforeAll
    static void startClusterClients() {
        FlinkPaimonTieringTestBase.beforeAll(CLUSTER.getClientConfig());
    }

    @AfterAll
    static void closeCatalog() throws Exception {
        paimonCatalog.close();
    }

    @Override
    protected FlussClusterExtension getFlussClusterExtension() {
        return CLUSTER;
    }

    @AfterEach
    void stopTiering() throws Exception {
        if (job != null) {
            job.cancel().get();
        }
    }

    @Test
    void testUpdatesAndDeletesAcrossSnapshots() throws Exception {
        Map<Integer, Tuple2<String, Long>> initial = tierFourSnapshots();
        checkOriginalSnapshot(initial);
    }

    @ParameterizedTest
    @CsvSource({"COMPACTED,false", "ARROW,false", "ARROW,true"})
    void testOffsetOnlyVersionsRetireAfterTiering(LogFormat logFormat, boolean clientArrow)
            throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(), "true");
        properties.put(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "3");
        properties.put(ConfigOptions.TABLE_CHANGELOG_IMAGE.key(), "WAL");
        properties.put(ConfigOptions.TABLE_KV_FORMAT.key(), "COMPACTED");
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), logFormat.name());
        Map<String, String> custom = new HashMap<>();
        custom.put("benchmark.paimon.offset-only", "true");
        custom.put("benchmark.paimon.client-arrow", Boolean.toString(clientArrow));
        createPkTable(path, 1, properties, custom);
        openDvTable(1);
        Replica leader = getLeaderReplica(new TableBucket(info.getTableId(), 0));
        assertThat(leader.getLogTablet().getLogFormat()).isEqualTo(logFormat);
        KvTablet kv = leader.getKvTablet();
        assertThat(kv.isOffsetOnly()).isTrue();
        assertThat(leader.getKvSnapshotManager()).isNull();
        assertThatThrownBy(() -> kv.multiGet(Collections.emptyList()))
                .isInstanceOf(UnsupportedOperationException.class);
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a"));
            writer.upsert(row(1, "b"));
            writer.upsert(row(2, "c"));
            writer.flush();
            assertThat(kv.pendingVersionCount()).isEqualTo(2);
            assertThat(leader.getLogTablet().getMinRetainOffset()).isZero();
            job = buildTieringJob(execEnv);
            checkSnapshot("1=b", "2=c");
            assertVersionsRetired(leader);

            writer.upsert(row(1, "d"));
            writer.delete(row(2, "c"));
            writer.flush();
            checkSnapshot("1=d");
            assertVersionsRetired(leader);

            writer.delete(row(1, "d"));
            writer.upsert(row(1, "e"));
            writer.upsert(row(2, "f"));
            writer.flush();
            checkSnapshot("1=e", "2=f");
            assertVersionsRetired(leader);
        }
    }

    private void assertVersionsRetired(Replica leader) throws Exception {
        retry(
                Duration.ofSeconds(5),
                () -> {
                    assertThat(leader.getKvTablet().pendingVersionCount()).isZero();
                    assertThat(leader.getLogTablet().getMinRetainOffset())
                            .isEqualTo(leader.getLogTablet().localLogEndOffset());
                });
    }

    @Test
    void testCompactionRelocatesKeysBeforeTheNextUpdate() throws Exception {
        Map<Integer, Tuple2<String, Long>> initial = tierFourSnapshots();
        // Only including the freshly flushed file reaches the four-file threshold on S5.
        admin.alterTable(
                        path,
                        Collections.singletonList(
                                TableChange.set(
                                        ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key(),
                                        "true")),
                        false)
                .get();
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            assertThat(table.getTableInfo().getTableConfig().isDataLakeAutoCompaction()).isTrue();
            long beforeCompaction = lake.snapshotManager().latestSnapshotId();
            assertThat(lake.store().newScan().readSimpleEntries()).hasSize(3);
            writer.upsert(row(4, "d2"));
            writer.flush();
            Map<Integer, Tuple2<String, Long>> compacted = checkSnapshot("3=c1", "4=d2");
            Snapshot replacement = lake.snapshotManager().latestSnapshot();
            assertThat(replacement.id()).isEqualTo(beforeCompaction + 1);
            assertThat(replacement.commitKind()).isEqualTo(Snapshot.CommitKind.OVERWRITE);
            Tuple2<String, Long> moved = compacted.get(3);
            assertThat(moved.f0).isNotEqualTo(initial.get(3).f0);
            assertThat(compacted.get(4).f0).isEqualTo(moved.f0);
            assertThat(lake.store().newScan().withSnapshot(replacement).readSimpleEntries())
                    .extracting(SimpleFileEntry::fileName)
                    .containsExactly(moved.f0);
            assertThat(deletionVectors(replacement)).isEmpty();

            writer.upsert(row(3, "c2"));
            writer.flush();
            Map<Integer, Tuple2<String, Long>> next = checkSnapshot("3=c2", "4=d2");
            assertThat(next.get(4)).isEqualTo(compacted.get(4));
            Map<String, DeletionVector> vectors =
                    deletionVectors(lake.snapshotManager().latestSnapshot());
            assertThat(vectors).containsOnlyKeys(moved.f0);
            assertThat(vectors.get(moved.f0).getCardinality()).isOne();
            assertThat(vectors.get(moved.f0).isDeleted(moved.f1)).isTrue();
        }

        checkOriginalSnapshot(initial);
    }

    private Map<Integer, Tuple2<String, Long>> tierFourSnapshots() throws Exception {
        createDvTable(1, Collections.singletonMap("paimon.compaction.min.file-num", "4"));
        writeRows(path, Arrays.asList(row(1, "a1"), row(2, "b1"), row(3, "c1")), false);
        job = buildTieringJob(execEnv);
        Map<Integer, Tuple2<String, Long>> initial = checkSnapshot("1=a1", "2=b1", "3=c1");

        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a2"));
            writer.delete(row(2, "b1"));
            writer.flush();
            Map<Integer, Tuple2<String, Long>> second = checkSnapshot("1=a2", "3=c1");
            assertThat(second.get(3)).isEqualTo(initial.get(3));

            writer.upsert(row(1, "a3"));
            writer.upsert(row(4, "d1"));
            writer.flush();
            Map<Integer, Tuple2<String, Long>> third = checkSnapshot("1=a3", "3=c1", "4=d1");
            assertThat(third.get(3)).isEqualTo(initial.get(3));

            writer.delete(row(1, "a3"));
            writer.flush();
            Map<Integer, Tuple2<String, Long>> fourth = checkSnapshot("3=c1", "4=d1");
            assertThat(fourth).containsEntry(3, third.get(3)).containsEntry(4, third.get(4));
            assertThat(lake.store().newScan().withKind(ScanMode.DELTA).readSimpleEntries())
                    .isEmpty();
        }
        return initial;
    }

    private void checkOriginalSnapshot(Map<Integer, Tuple2<String, Long>> initial)
            throws Exception {
        FileStoreTable original =
                lake.copy(
                        Collections.singletonMap(
                                CoreOptions.SCAN_SNAPSHOT_ID.key(),
                                Long.toString(Snapshot.FIRST_SNAPSHOT_ID)));
        assertThat(readRows(original, "1=a1", "2=b1", "3=c1")).isEqualTo(initial);
    }

    @Test
    void testFileRolloverAndRepeatedChangesInTwoBuckets() throws Exception {
        createDvTable(2, Collections.singletonMap("paimon.target-file-row-num", "2"));
        List<Integer> firstBucket = threeKeysInBucket(0);
        List<Integer> secondBucket = threeKeysInBucket(1);
        int updated = firstBucket.get(0);
        int reinserted = secondBucket.get(0);
        List<Integer> keys = new ArrayList<>(firstBucket);
        keys.addAll(secondBucket);

        // Flush distinct WAL batches before starting tiering so all changes belong to one round.
        try (Table table = conn.getTable(path)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(updated, "old"));
            writer.upsert(row(reinserted, "old"));
            writer.flush();
            writer.upsert(row(updated, "intermediate"));
            writer.delete(row(reinserted, "old"));
            writer.flush();
            for (int id : keys) {
                writer.upsert(row(id, "v" + id));
            }
            writer.flush();
        }

        job = buildTieringJob(execEnv);
        Map<Integer, Tuple2<String, Long>> positions =
                checkSnapshot(keys.stream().map(id -> id + "=v" + id).toArray(String[]::new));
        assertThat(lake.snapshotManager().latestSnapshotId()).isEqualTo(Snapshot.FIRST_SNAPSHOT_ID);
        for (List<Integer> bucket : Arrays.asList(firstBucket, secondBucket)) {
            assertThat(bucket.stream().map(id -> positions.get(id).f0).distinct()).hasSize(2);
            assertThat(bucket)
                    .extracting(id -> positions.get(id).f1)
                    .containsExactlyInAnyOrder(0L, 1L, 0L);
        }
    }

    private Map<String, DeletionVector> deletionVectors(Snapshot snapshot) {
        IndexFileHandler handler = lake.store().newIndexFileHandler();
        return handler.readAllDeletionVectors(
                BinaryRow.EMPTY_ROW,
                0,
                handler.scan(snapshot, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, 0));
    }

    private List<Integer> threeKeysInBucket(int bucket) {
        List<Integer> keys =
                IntStream.rangeClosed(1, 100)
                        .filter(id -> bucketOf(id) == bucket)
                        .limit(3)
                        .boxed()
                        .collect(Collectors.toList());
        assertThat(keys).hasSize(3);
        return keys;
    }

    private void createDvTable(int bucketCount, Map<String, String> options) throws Exception {
        createPkTable(
                path,
                bucketCount,
                Collections.singletonMap(
                        ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED.key(), "true"),
                options);
        openDvTable(bucketCount);
    }

    private void openDvTable(int bucketCount) throws Exception {
        info = admin.getTableInfo(path).get();
        buckets = BucketCalculator.forBucketKeyRow(info);
        lake = (FileStoreTable) paimonCatalog.getTable(toPaimon(path));
        assertThat(lake.primaryKeys()).isEmpty();
        assertThat(lake.coreOptions().deletionVectorsEnabled()).isTrue();
        assertThat(lake.coreOptions().bucket()).isEqualTo(bucketCount);
        assertThat(lake.schema().bucketKeys()).isEqualTo(info.getBucketKeys());
        execEnv.enableCheckpointing(1000);
    }

    private Map<Integer, Tuple2<String, Long>> checkSnapshot(String... expectedRows)
            throws Exception {
        Map<TableBucket, Long> offsets = new HashMap<>();
        for (int i = 0; i < info.getNumBuckets(); i++) {
            TableBucket bucket = new TableBucket(info.getTableId(), i);
            offsets.put(bucket, getLeaderReplica(bucket).getLogTablet().localLogEndOffset());
        }
        assertReplicaStatus(offsets);
        Snapshot snapshot = lake.snapshotManager().latestSnapshot();
        assertThat(snapshot.commitKind()).isNotEqualTo(Snapshot.CommitKind.COMPACT);
        LakeSnapshot readable = admin.getReadableLakeSnapshot(path).get();
        assertThat(readable.getSnapshotId()).isEqualTo(snapshot.id());
        assertThat(readable.getTableBucketsOffset()).isEqualTo(offsets);
        checkFlussOffsetsInSnapshot(path, offsets);
        assertThat(snapshot.properties())
                .containsEntry(
                        FLUSS_LAKE_SNAP_POSITION_INDEX_DELTA_MANIFEST_PROPERTY,
                        admin.getPositionIndexDeltaManifestPath(info.getTableId(), snapshot.id())
                                .get());
        for (TableBucket bucket : offsets.keySet()) {
            retry(
                    Duration.ofMinutes(1),
                    () ->
                            assertThat(
                                            admin.getDeletionVectors(path, bucket, snapshot.id())
                                                    .thenApply(DeletionVectors::getLogStartOffset))
                                    .succeedsWithin(Duration.ofSeconds(5))
                                    .isEqualTo(offsets.get(bucket)));
        }

        Map<Integer, Tuple2<String, Long>> positions = readRows(lake, expectedRows);
        checkPositionIndex(snapshot.id(), positions);
        return positions;
    }

    private int bucketOf(int id) {
        return buckets.getBucketId(buckets.encodeKey(row(id)), info.getNumBuckets());
    }

    // Paimon reports physical positions before DV filtering. Counting visible rows would
    // give the wrong ordinal whenever a preceding row has been deleted.
    private Map<Integer, Tuple2<String, Long>> readRows(FileStoreTable view, String... expected)
            throws Exception {
        Map<Integer, Tuple2<String, Long>> positions = new HashMap<>();
        List<String> rows = new ArrayList<>();
        for (Split split : view.newReadBuilder().newScan().plan().splits()) {
            int bucket = ((DataSplit) split).bucket();
            try (RecordReader<InternalRow> reader = view.newRead().createReader(split)) {
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        FileRecordIterator<InternalRow> file =
                                (FileRecordIterator<InternalRow>) batch;
                        InternalRow row;
                        while ((row = file.next()) != null) {
                            int id = row.getInt(0);
                            assertThat(bucketOf(id)).isEqualTo(bucket);
                            rows.add(id + "=" + row.getString(1));
                            positions.put(
                                    id,
                                    Tuple2.of(file.filePath().getName(), file.returnedPosition()));
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                }
            }
        }
        assertThat(rows).containsExactlyInAnyOrder(expected);
        return positions;
    }

    private void checkPositionIndex(long snapshotId, Map<Integer, Tuple2<String, Long>> positions)
            throws Exception {
        List<LakeSnapshotMetadata> history =
                CLUSTER.getZooKeeperClient()
                        .getLakeTable(info.getTableId())
                        .get()
                        .getLakeSnapshotMetadatas();
        assertThat(history.get(history.size() - 1).getSnapshotId()).isEqualTo(snapshotId);
        KeyEncoder encoder =
                KeyEncoder.ofPrimaryKeyEncoder(
                        info.getRowType(),
                        info.getPhysicalPrimaryKeys(),
                        info.getTableConfig(),
                        info.isDefaultBucketKey());
        for (int i = 0; i < info.getNumBuckets(); i++) {
            TableBucket bucket = new TableBucket(info.getTableId(), i);
            Map<ByteArrayWrapper, Tuple2<String, Long>> indexed = readIndex(bucket, history);
            for (Map.Entry<Integer, Tuple2<String, Long>> entry : positions.entrySet()) {
                int id = entry.getKey();
                if (bucketOf(id) == i) {
                    byte[] key = encoder.encodeKey(row(id, ""));
                    assertThat(indexed.remove(new ByteArrayWrapper(key)))
                            .as("position of key %s", id)
                            .isEqualTo(entry.getValue());
                }
            }
            assertThat(indexed).as("unexpected keys in %s", bucket).isEmpty();
        }
    }

    // Apply the published SSTs in registration order so tombstones remove earlier mappings.
    private Map<ByteArrayWrapper, Tuple2<String, Long>> readIndex(
            TableBucket bucket, List<LakeSnapshotMetadata> history) throws Exception {
        FlussPositionIndexStore store =
                new FlussPositionIndexStore(
                        FlussPaths.remoteLakeTableSnapshotDir(info, clientConf));
        Map<Long, String> files = new HashMap<>();
        Map<ByteArrayWrapper, Tuple2<String, Long>> positions = new HashMap<>();
        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB db =
                        RocksDB.open(
                                options,
                                Files.createTempDirectory(tempDir.toPath(), "index").toString());
                IngestExternalFileOptions ingest = new IngestExternalFileOptions()) {
            for (LakeSnapshotMetadata snapshot : history) {
                try (LocalBucketDelta delta =
                        store.downloadBucket(snapshot.toRegisteredIndexDelta(), bucket, tempDir)) {
                    files.values().removeAll(delta.getRemovedFiles());
                    files.putAll(delta.getAddedFiles());
                    if (!delta.getLocalSsts().isEmpty()) {
                        db.ingestExternalFile(delta.getLocalSsts(), ingest);
                    }
                }
            }
            assertThat(
                            lake.store()
                                    .newScan()
                                    .withSnapshot(history.get(history.size() - 1).getSnapshotId())
                                    .withBucket(bucket.getBucket())
                                    .readSimpleEntries())
                    .extracting(SimpleFileEntry::fileName)
                    .containsExactlyInAnyOrderElementsOf(files.values());
            try (RocksIteratorWrapper iterator = new RocksIteratorWrapper(db.newIterator())) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    FilePos pos = FilePos.decode(iterator.value());
                    positions.put(
                            new ByteArrayWrapper(iterator.key()),
                            Tuple2.of(files.get(pos.getFileId()), pos.getRowPosition()));
                }
            }
        }
        return positions;
    }
}
