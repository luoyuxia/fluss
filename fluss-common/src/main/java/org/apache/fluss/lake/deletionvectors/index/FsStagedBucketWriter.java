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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.TableBucket;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.ASSIGNED_FILE_IDS_VERSION;
import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.STAGED_FORMAT_VERSION;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Writes a staged bucket part with either local or already assigned file IDs. */
final class FsStagedBucketWriter implements StagedBucketWriter {
    private static final byte[] DELETED = new byte[0];

    private final TableBucket bucket;
    private final long baseSnapshotId;
    private final long stageId;
    private final long firstFileId;
    private final RollingSstWriter ssts;
    private final Map<Long, String> files = new HashMap<>();
    private final List<String> removedFiles = new ArrayList<>();
    private long lastCheckedFileId = -1L;

    FsStagedBucketWriter(
            TableBucket bucket,
            long baseSnapshotId,
            long stageId,
            long firstFileId,
            File localDir,
            FsPath dir) {
        this.bucket = bucket;
        this.baseSnapshotId = baseSnapshotId;
        this.stageId = stageId;
        this.firstFileId = firstFileId;
        this.ssts = new RollingSstWriter(localDir, dir);
    }

    @Override
    public void put(byte[] key, FilePos pos) throws IOException {
        if (firstFileId >= 0) {
            long id = Math.addExact(firstFileId, pos.getFileId());
            // The committer will not iterate this SST. Validate each reference here,
            // avoiding a map lookup for successive positions in the same file.
            if (id < firstFileId || (id != lastCheckedFileId && !files.containsKey(id))) {
                throw new IOException("Position index file ID " + id + " has no data file.");
            }
            lastCheckedFileId = id;
            ssts.putPosition(key, id, pos.getRowPosition());
        } else {
            ssts.put(key, pos.encode());
        }
    }

    @Override
    public void delete(byte[] key) throws IOException {
        if (firstFileId >= 0) {
            ssts.delete(key);
        } else {
            // The SST iterator used to remap local IDs skips tombstones.
            ssts.put(key, DELETED);
        }
    }

    @Override
    public void addFile(long fileId, String fileName) {
        if (firstFileId >= 0) {
            checkArgument(fileId >= 0, "Negative local file ID %s.", fileId);
            fileId = Math.addExact(firstFileId, fileId);
        }
        checkArgument(
                files.putIfAbsent(fileId, fileName) == null,
                "File id %s of %s is added twice.",
                fileId,
                bucket);
    }

    @Override
    public void removeFile(String fileName) {
        removedFiles.add(fileName);
    }

    @Override
    public StagedBucketDelta finish() throws IOException {
        return new StagedBucketDelta(
                bucket,
                baseSnapshotId,
                stageId,
                firstFileId >= 0 ? ASSIGNED_FILE_IDS_VERSION : STAGED_FORMAT_VERSION,
                ssts.finish(),
                files,
                removedFiles);
    }

    @Override
    public void close() {
        ssts.close();
    }
}
