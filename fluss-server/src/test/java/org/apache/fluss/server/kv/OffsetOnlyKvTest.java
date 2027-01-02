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

import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Key;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;

import org.junit.jupiter.api.Test;

import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO_PK;
import static org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.NO_SUPERSEDED_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests the handover from buffered writes to the installed lake index. */
class OffsetOnlyKvTest {

    private final KvPreWriteBuffer buffer =
            new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);
    private final Key first = Key.of(new byte[] {1});
    private final Key second = Key.of(new byte[] {2});
    private final OffsetOnlyKv versions =
            new OffsetOnlyKv(DATA1_TABLE_INFO_PK, buffer, key -> key[0] == 1 || key[0] == 2);

    @Test
    void testOlderSnapshotKeepsConcurrentUpdate() throws Exception {
        buffer.insert(first, OffsetOnlyKv.encode(0), 0);
        buffer.insert(second, OffsetOnlyKv.encode(1), 1);
        flush(2);
        buffer.update(first, OffsetOnlyKv.encode(2), 2, 0);
        flush(3);

        versions.discardBefore(2);
        assertThat(versions.size()).isOne();
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(2);
        assertThat(versions.lookupVersionOffset(second)).isEqualTo(OffsetOnlyKv.IN_LAKE);
        Key absent = Key.of(new byte[] {3});
        assertThat(versions.lookupVersionOffset(absent)).isEqualTo(NO_SUPERSEDED_VERSION);

        versions.discardBefore(3);
        assertThat(versions.size()).isZero();
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(OffsetOnlyKv.IN_LAKE);
    }

    @Test
    void testDeleteMasksLakeUntilReinsert() throws Exception {
        buffer.delete(first, 1, OffsetOnlyKv.IN_LAKE);
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(NO_SUPERSEDED_VERSION);
        flush(2);
        versions.discardBefore(1);
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(NO_SUPERSEDED_VERSION);

        buffer.insert(first, OffsetOnlyKv.encode(2), 2);
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(2);
        buffer.truncateTo(2, KvPreWriteBuffer.TruncateReason.DUPLICATED);
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(NO_SUPERSEDED_VERSION);
        buffer.insert(first, OffsetOnlyKv.encode(2), 2);
        flush(3);
        versions.discardBefore(2);
        assertThat(versions.lookupVersionOffset(first)).isEqualTo(2);
    }

    private void flush(long exclusiveOffset) {
        KvPreWriteBuffer.PreparedFlush flush = buffer.prepareFlush(exclusiveOffset);
        versions.flush(flush.entries());
        buffer.completeFlush(flush);
    }
}
