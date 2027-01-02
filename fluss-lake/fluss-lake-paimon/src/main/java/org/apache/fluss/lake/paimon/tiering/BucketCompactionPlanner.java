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

import org.apache.fluss.metadata.TableBucket;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.io.DataFileMeta;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToLongFunction;

/** Selects one bounded rewrite per bucket, using live row fractions to estimate output sizes. */
final class BucketCompactionPlanner {
    static final String OPTION = "benchmark.paimon.bucket-compaction";

    private static final int INPUT_BUDGET_IN_FILES = 4;
    private static final double LOW_WATERMARK_FRACTION = 0.75;
    private static final double FILE_DELETE_RATIO_THRESHOLD = 0.5;

    // A split can move to a different reader. Losing this hint delays reclamation until
    // the high watermark is reached again. File selection always uses the current snapshot.
    private final Set<TableBucket> draining = ConcurrentHashMap.newKeySet();

    List<DataFileMeta> plan(
            TableBucket bucket,
            CoreOptions options,
            List<DataFileMeta> restored,
            List<DataFileMeta> appended,
            ToLongFunction<String> deletedRows) {
        long smallLimit = options.compactionFileSize(false);
        List<Candidate> dirty = new ArrayList<>();
        List<Candidate> small = new ArrayList<>();
        long rows = 0;
        long dead = 0;
        for (DataFileMeta file : restored) {
            long count = deletedRows.applyAsLong(file.fileName());
            rows += file.rowCount();
            dead += count;
            if (count > 0 || file.fileSize() < smallLimit) {
                Candidate candidate = new Candidate(file, count);
                if (count > 0) {
                    dirty.add(candidate);
                }
                if (file.fileSize() < smallLimit) {
                    small.add(candidate);
                }
            }
        }
        for (DataFileMeta file : appended) {
            rows += file.rowCount();
            if (file.fileSize() < smallLimit) {
                small.add(new Candidate(file, 0));
            }
        }

        // Include the current append in the physical row count. Removing d invalid rows
        // changes both sides of the ratio to (dead - d) / (rows - d).
        double high = options.compactionDeleteRatioThreshold();
        double low = high * LOW_WATERMARK_FRACTION;
        boolean reclaimBucket =
                dead > 0
                        && (dead >= high * rows
                                || (draining.contains(bucket) && dead > low * rows));
        int minFiles = options.compactionMinFileNum();

        long target = options.targetFileSize(false);
        long budget = target * INPUT_BUDGET_IN_FILES;
        long input = 0;
        long live = 0;
        long removed = 0;
        List<DataFileMeta> chosen = new ArrayList<>();
        if (!reclaimBucket) {
            // Cold rows elsewhere in the bucket can hide heavily deleted files.
            dirty.removeIf(f -> f.ratio() < FILE_DELETE_RATIO_THRESHOLD);
            if (dirty.isEmpty() && small.size() < minFiles) {
                draining.remove(bucket);
                return Collections.emptyList();
            }
        }
        dirty.sort(
                Comparator.comparingDouble(Candidate::ratio)
                        .reversed()
                        .thenComparingLong(f -> f.file.minSequenceNumber()));
        for (Candidate f : dirty) {
            if (!f.empty()) {
                if (f.ratio() < FILE_DELETE_RATIO_THRESHOLD
                        && dead - removed <= low * (rows - removed)) {
                    break;
                }
                // A single oversized file must still make progress.
                if (input > 0 && input + f.file.fileSize() > budget) {
                    break;
                }
                input += f.file.fileSize();
            }
            chosen.add(f.file);
            f.selected = true;
            removed += f.dead;
            live += f.liveBytes();
        }
        if (reclaimBucket && dead - removed > low * (rows - removed)) {
            draining.add(bucket);
        } else {
            draining.remove(bucket);
        }

        appendSmallFiles(chosen, small, target, smallLimit, minFiles, budget - input, live);
        return chosen;
    }

    private static void appendSmallFiles(
            List<DataFileMeta> chosen,
            List<Candidate> small,
            long target,
            long smallLimit,
            int minFiles,
            long budget,
            long live) {
        // A DV-bearing file can be eligible for both queues. Never rewrite it twice.
        // Estimate whether the last output needs topping up before rolling a new file.
        small.removeIf(f -> f.selected);
        small.sort(Comparator.comparingLong(f -> f.file.minSequenceNumber()));
        long remainder = live % target;
        boolean fill = remainder > 0 && remainder < smallLimit;
        if (!fill && small.size() < minFiles) {
            return;
        }
        // Limit the wait when the input trickles in too slowly to fill a file.
        long maxFiles = 2L * minFiles;
        int count = 0;
        long added = 0;
        for (Candidate f : small) {
            if (f.file.fileSize() > budget) {
                break;
            }
            budget -= f.file.fileSize();
            added += f.liveBytes();
            count++;
            if (remainder + added >= target || count >= maxFiles) {
                break;
            }
        }
        if (fill || (count >= 2 && (added >= target || count >= maxFiles))) {
            for (int i = 0; i < count; i++) {
                chosen.add(small.get(i).file);
            }
        }
    }

    private static final class Candidate {
        private final DataFileMeta file;
        private final long dead;
        private boolean selected;

        private Candidate(DataFileMeta file, long dead) {
            this.file = file;
            this.dead = dead;
        }

        private boolean empty() {
            return dead == file.rowCount();
        }

        private double ratio() {
            return empty() ? 1.0 : (double) dead / file.rowCount();
        }

        private long liveBytes() {
            return Math.round(file.fileSize() * (1.0 - ratio()));
        }
    }
}
