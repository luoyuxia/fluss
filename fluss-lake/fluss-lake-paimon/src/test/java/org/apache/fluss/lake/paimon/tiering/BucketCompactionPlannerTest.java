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
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.stats.SimpleStats;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** File selection tests for the experimental per-bucket Paimon compaction policy. */
class BucketCompactionPlannerTest {
    private static final TableBucket BUCKET = new TableBucket(1L, 0);
    private static final CoreOptions OPTIONS =
            new CoreOptions(Collections.singletonMap("target-file-size", "16 mb"));

    private final BucketCompactionPlanner planner = new BucketCompactionPlanner();

    @Test
    void testReclaimHalfDeletedFileInMostlyCleanBucket() {
        DataFileMeta hot = file(0, 16, 100);
        DataFileMeta cold = file(1, 16, 300);
        List<DataFileMeta> files = Arrays.asList(hot, cold);
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                files,
                                Collections.emptyList(),
                                name -> name.equals(hot.fileName()) ? 49 : 0))
                .isEmpty();
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                files,
                                Collections.emptyList(),
                                name -> name.equals(hot.fileName()) ? 50 : 0))
                .containsExactly(hot);
    }

    @Test
    void testFileReclamationSharesBudgetWithoutStartingBucketDrain() {
        DataFileMeta older = file(0, 32, 100);
        DataFileMeta newer = file(1, 48, 100);
        DataFileMeta cold = file(2, 16, 600);
        List<DataFileMeta> files = Arrays.asList(older, newer, cold);
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                files,
                                Collections.emptyList(),
                                name -> {
                                    if (name.equals(cold.fileName())) {
                                        return 0;
                                    }
                                    return name.equals(older.fileName()) ? 50 : 80;
                                }))
                .containsExactly(newer);
        // A file-only rewrite must not turn the 15% low watermark into a trigger.
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                files,
                                Collections.emptyList(),
                                name -> name.equals(cold.fileName()) ? 96 : 16))
                .isEmpty();
    }

    @Test
    void testReclaimAnotherHalfDeletedFileAfterReachingLowWatermark() {
        DataFileMeta first = file(0, 16, 100);
        DataFileMeta second = file(1, 16, 100);
        DataFileMeta cold = file(2, 16, 300);
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                Arrays.asList(second, cold, first),
                                Collections.emptyList(),
                                name -> name.equals(cold.fileName()) ? 0 : 50))
                .containsExactly(first, second);
    }

    @Test
    void testCountAppendedRowsBeforeDecidingToReclaim() {
        List<DataFileMeta> old = Collections.singletonList(file(0, 16, 100));
        List<DataFileMeta> fresh = Collections.singletonList(file(1, 4, 25));
        assertThat(planner.plan(BUCKET, OPTIONS, old, fresh, name -> 24)).isEmpty();
        assertThat(planner.plan(BUCKET, OPTIONS, old, fresh, name -> 25))
                .containsExactlyElementsOf(old);
    }

    @Test
    void testFillReclaimedFileWithoutSelectingAnInputTwice() {
        DataFileMeta old = file(0, 10, 100);
        DataFileMeta clean = file(1, 16, 100);
        DataFileMeta fresh = file(2, 4, 25);
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                Arrays.asList(clean, old),
                                Collections.singletonList(fresh),
                                name -> name.equals(old.fileName()) ? 50 : 0))
                .containsExactly(old, fresh);
    }

    @Test
    void testBoundedReclamationContinuesOnlyForTheSameBucket() {
        List<DataFileMeta> files = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            files.add(file(i, 16, 100));
        }
        List<DataFileMeta> none = Collections.emptyList();
        assertThat(planner.plan(BUCKET, OPTIONS, files, none, name -> 20))
                .containsExactlyElementsOf(files.subList(0, 4));
        // 16% is between the two watermarks. Only the first bucket is draining.
        assertThat(planner.plan(new TableBucket(1L, 1), OPTIONS, files, none, name -> 16))
                .isEmpty();
        assertThat(planner.plan(BUCKET, OPTIONS, files, none, name -> 16))
                .containsExactly(files.get(0), files.get(1));
        assertThat(planner.plan(BUCKET, OPTIONS, files, none, name -> 16)).isEmpty();
    }

    @Test
    void testReclaimHighestRatioFirstAndAllowOneOversizedFile() {
        DataFileMeta first = file(0, 16, 100);
        DataFileMeta second = file(1, 80, 100);
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                Arrays.asList(first, second),
                                Collections.emptyList(),
                                name -> name.equals(second.fileName()) ? 60 : 20))
                .containsExactly(second);
    }

    @Test
    void testDropFullyDeletedFileBelowWatermark() {
        DataFileMeta clean = file(0, 16, 100);
        DataFileMeta empty = file(1, 1, 1);
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                Arrays.asList(clean, empty),
                                Collections.emptyList(),
                                name -> name.equals(empty.fileName()) ? 1 : 0))
                .containsExactly(empty);
    }

    @Test
    void testCompactAtTargetSizeOrBacklogLimit() {
        List<DataFileMeta> small = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            small.add(file(i, 1, 10));
        }
        assertThat(
                        planner.plan(
                                BUCKET,
                                OPTIONS,
                                small.subList(0, 9),
                                Collections.emptyList(),
                                name -> 0))
                .isEmpty();
        assertThat(planner.plan(BUCKET, OPTIONS, small, Collections.emptyList(), name -> 0))
                .containsExactlyElementsOf(small);
        small.set(0, file(0, 10, 100));
        assertThat(planner.plan(BUCKET, OPTIONS, small, Collections.emptyList(), name -> 0))
                .containsExactlyElementsOf(small.subList(0, 7));
    }

    private static DataFileMeta file(int id, int mib, long rows) {
        return DataFileMeta.forAppend(
                "data-" + id + ".parquet",
                mib * 1024L * 1024L,
                rows,
                SimpleStats.EMPTY_STATS,
                id,
                id,
                0,
                Collections.emptyList(),
                null,
                FileSource.APPEND,
                null,
                null,
                null,
                null);
    }
}
