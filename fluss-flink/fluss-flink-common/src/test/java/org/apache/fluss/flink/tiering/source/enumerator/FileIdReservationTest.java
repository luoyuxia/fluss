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

package org.apache.fluss.flink.tiering.source.enumerator;

import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.flink.tiering.event.FileIdRequest;
import org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator.TieringTable;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for table-wide file ID allocation in the tiering coordinator. */
class FileIdReservationTest {
    private static final TablePath PATH = TablePath.of("db", "orders");

    @Test
    void testDisjointRangesAndStaleRequests() {
        TieringTable table = new TieringTable(1L, 1L, PATH);
        table.startRound(100L, PositionIndexDeltaBase.EMPTY_LAKE);
        FileIdRequest first = request(0, 100L, -1L, 3);
        assertThat(table.reserveFileIds(first)).isZero();
        assertThat(table.reserveFileIds(request(1, 100L, -1L, 2))).isEqualTo(3L);
        table.startRound(101L, new PositionIndexDeltaBase(10L, 12L));
        assertThat(table.reserveFileIds(first)).isEqualTo(-1L);
        assertThat(table.reserveFileIds(request(0, 100L, 10L, 1))).isEqualTo(-1L);
        assertThat(table.reserveFileIds(request(0, 101L, 9L, 1))).isEqualTo(-1L);
        assertThat(table.reserveFileIds(request(0, 101L, 10L, 1))).isEqualTo(13L);
    }

    @Test
    void testInvalidCountAndOverflowDoNotAdvanceCounter() {
        TieringTable table = new TieringTable(1L, 1L, PATH);
        table.startRound(100L, new PositionIndexDeltaBase(1L, Long.MAX_VALUE - 1));
        assertThat(table.reserveFileIds(request(0, 100L, 1L, 0))).isEqualTo(-1L);
        assertThat(table.reserveFileIds(request(0, 100L, 1L, 2))).isEqualTo(-1L);
        assertThat(table.reserveFileIds(request(0, 100L, 1L, 1))).isEqualTo(Long.MAX_VALUE);
        assertThat(table.reserveFileIds(request(0, 100L, 1L, 1))).isEqualTo(-1L);
    }

    private static FileIdRequest request(int bucket, long round, long snapshot, int count) {
        return new FileIdRequest(
                new TieringLogSplit(
                        PATH,
                        new TableBucket(1L, bucket),
                        null,
                        0,
                        1,
                        2,
                        false,
                        bucket,
                        round,
                        snapshot),
                count);
    }
}
