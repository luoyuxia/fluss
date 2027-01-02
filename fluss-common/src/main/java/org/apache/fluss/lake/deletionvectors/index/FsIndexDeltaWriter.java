/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.fs.FSDataInputStream;
import org.apache.fluss.fs.FSDataOutputStream;
import org.apache.fluss.fs.FileSystem;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.BucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyFromLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.copyToLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.deleteOrThrow;
import static org.apache.fluss.fs.utils.FileSystemUtils.writeBytes;
import static org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore.createTempDirectory;
import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.ASSIGNED_FILE_IDS_VERSION;
import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.STAGED_FORMAT_VERSION;
import static org.apache.fluss.lake.deletionvectors.index.RowPosDeltaManifest.partitionKey;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Writes a delta of a {@link FlussPositionIndexStore} into a directory of its own. The delta
 * manifest is written last, so the delta stays invisible until {@link #finish} succeeds.
 */
final class FsIndexDeltaWriter implements IndexDeltaWriter {

    private final IndexLayout layout;
    // null to use the JVM's temporary directory
    @Nullable private final File localTmpDir;
    private final long deltaId;
    private final long baseSnapshotId;
    private final long baseMaxFileId;

    @GuardedBy("lock")
    private final Set<Long> addedFileIds = new HashSet<>();

    private final Object lock = new Object();

    @GuardedBy("lock")
    private long maxFileId;

    // the buckets added so far, also those still being published
    @GuardedBy("lock")
    private final Set<TableBucket> addedBuckets = new HashSet<>();

    @GuardedBy("lock")
    private final Map<TableBucket, BucketDelta> buckets = new HashMap<>();

    @GuardedBy("lock")
    private boolean finishing;

    // set once the delta manifest is written
    @Nullable private LakeIndexRegistration registration;

    FsIndexDeltaWriter(
            IndexLayout layout,
            @Nullable File localTmpDir,
            long deltaId,
            long baseSnapshotId,
            long maxFileId) {
        this.layout = layout;
        this.localTmpDir = localTmpDir;
        this.deltaId = deltaId;
        this.baseSnapshotId = baseSnapshotId;
        this.baseMaxFileId = maxFileId;
        this.maxFileId = maxFileId;
    }

    @Override
    public void addStagedBucket(StagedBucketDelta staged) throws IOException {
        TableBucket bucket = staged.getBucket();
        boolean assigned = staged.getFormatVersion() == ASSIGNED_FILE_IDS_VERSION;
        checkArgument(
                assigned || staged.getFormatVersion() == STAGED_FORMAT_VERSION,
                "Unsupported staged position index part version: %s",
                staged.getFormatVersion());
        checkArgument(
                staged.getBaseSnapshotId() == baseSnapshotId,
                "The index part of %s is staged on snapshot %s, but the delta applies to"
                        + " snapshot %s.",
                bucket,
                staged.getBaseSnapshotId(),
                baseSnapshotId);
        Map<Long, Long> newIds = new HashMap<>();
        Map<Long, String> addedFiles = new HashMap<>();
        synchronized (lock) {
            checkState(!finishing, "Index delta %s is finished.", deltaId);
            checkArgument(
                    addedBuckets.add(bucket), "Index delta %s already has %s.", deltaId, bucket);
            for (Map.Entry<Long, String> f : new TreeMap<>(staged.getFiles()).entrySet()) {
                // Buckets can finish in a different order from their reservations.
                long id = assigned ? f.getKey() : Math.incrementExact(maxFileId);
                checkArgument(
                        id > baseMaxFileId && addedFileIds.add(id),
                        "Position index file ID %s is already in use.",
                        id);
                maxFileId = Math.max(maxFileId, id);
                if (!assigned) {
                    newIds.put(f.getKey(), id);
                }
                addedFiles.put(id, f.getValue());
            }
        }
        BucketDelta delta =
                new BucketDelta(publish(staged, newIds), addedFiles, staged.getRemovedFiles());
        synchronized (lock) {
            buckets.put(bucket, delta);
        }
    }

    @Override
    public LakeIndexRegistration finish() throws IOException {
        Map<Long, Map<Integer, BucketDelta>> partitions = new TreeMap<>();
        long newMaxFileId;
        synchronized (lock) {
            checkState(!finishing, "Index delta %s is finished.", deltaId);
            checkState(
                    buckets.size() == addedBuckets.size(),
                    "Index delta %s has a bucket that failed to be added.",
                    deltaId);
            finishing = true;
            for (Map.Entry<TableBucket, BucketDelta> e : buckets.entrySet()) {
                if (!e.getValue().isEmpty()) {
                    partitions
                            .computeIfAbsent(partitionKey(e.getKey()), k -> new HashMap<>())
                            .put(e.getKey().getBucket(), e.getValue());
                }
            }
            newMaxFileId = maxFileId;
        }
        Map<Long, Set<Integer>> touched = new TreeMap<>();
        for (Map.Entry<Long, Map<Integer, BucketDelta>> p : partitions.entrySet()) {
            long pid = p.getKey();
            writeBytes(
                    layout.partitionManifestPath(deltaId, pid == -1L ? null : pid),
                    new RowPosPartitionManifest(p.getValue()).toJsonBytes(),
                    FileSystem.WriteMode.NO_OVERWRITE);
            touched.put(pid, p.getValue().keySet());
        }
        RowPosDeltaManifest manifest =
                new RowPosDeltaManifest(baseSnapshotId, newMaxFileId, touched);
        FsPath path = layout.deltaManifestPath(deltaId);
        // Written last: the delta is complete once this file exists.
        writeBytes(path, manifest.toJsonBytes(), FileSystem.WriteMode.NO_OVERWRITE);
        registration = manifest.registration(path.toString());
        return registration;
    }

    @Override
    public void close() throws IOException {
        if (registration == null) {
            deleteOrThrow(layout.deltaDir(deltaId), true);
        }
    }

    /** Publishes the staged SSTs, remapping local IDs only when necessary. */
    private List<SstFileEntry> publish(StagedBucketDelta staged, Map<Long, Long> newIds)
            throws IOException {
        if (staged.getSsts().isEmpty()) {
            return Collections.emptyList();
        }
        FsPath source = layout.stageDir(staged.getStageId());
        FsPath target = layout.bucketDir(deltaId, staged.getBucket());
        if (staged.getFormatVersion() == ASSIGNED_FILE_IDS_VERSION) {
            // Keep the stage intact until the commit succeeds. Copy the bytes, including
            // tombstones, without opening a RocksDB iterator or building a second SST.
            for (SstFileEntry file : staged.getSsts()) {
                FsPath src = new FsPath(source, file.getFileName());
                FsPath dst = new FsPath(target, file.getFileName());
                try (FSDataInputStream in = src.getFileSystem().open(src);
                        FSDataOutputStream out =
                                dst.getFileSystem()
                                        .create(dst, FileSystem.WriteMode.NO_OVERWRITE)) {
                    IOUtils.copyBytes(in, out, false);
                    if (out.getPos() != file.getFileSize()) {
                        throw new IOException("Unexpected staged SST length for " + src);
                    }
                }
            }
            return staged.getSsts();
        }
        File tmp = createTempDirectory(localTmpDir, "fluss-pkidx-publish-");
        try {
            List<SstFileEntry> published = new ArrayList<>();
            for (SstFileEntry f : staged.getSsts()) {
                File in = new File(tmp, "staged-" + f.getFileName());
                copyToLocal(new FsPath(source, f.getFileName()), in); // throws if gone
                File out = new File(tmp, f.getFileName());
                StagedSstRewriter.rewrite(in, out, newIds);
                copyFromLocal(out, new FsPath(target, f.getFileName()));
                published.add(new SstFileEntry(f.getFileName(), out.length()));
                Files.delete(in.toPath());
                Files.delete(out.toPath());
            }
            return published;
        } finally {
            FileUtils.deleteDirectoryQuietly(tmp);
        }
    }
}
