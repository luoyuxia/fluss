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

package org.apache.fluss.flink.tiering.event;

import org.apache.fluss.client.tiering.TieringSplit;

import org.apache.flink.api.connector.source.SourceEvent;

import java.util.UUID;

/** Reserves a range of position index file IDs for one completed split. */
public final class FileIdRequest implements SourceEvent {
    private static final long serialVersionUID = 1L;

    private final UUID requestId = UUID.randomUUID();
    private final long tableId;
    private final long baseSnapshotId;
    private final long roundTimestamp;
    private final int count;

    /** Creates a request for the split's appended and compacted files. */
    public FileIdRequest(TieringSplit split, int count) {
        this.tableId = split.getTableBucket().getTableId();
        this.baseSnapshotId = split.getBaseLakeSnapshotId();
        this.roundTimestamp = split.getTieringRoundTimestamp();
        this.count = count;
    }

    /** Returns the ID used to match the response on the reader. */
    public UUID getRequestId() {
        return requestId;
    }

    /** Returns the table being tiered. */
    public long getTableId() {
        return tableId;
    }

    /** Returns whether this request belongs to the given snapshot and tiering round. */
    public boolean matches(long snapshotId, long timestamp) {
        return baseSnapshotId == snapshotId && roundTimestamp == timestamp;
    }

    /** Returns the number of consecutive IDs requested. */
    public int getCount() {
        return count;
    }

    /** The first ID of the reserved range, or -1 for a rejected request. */
    public static final class Response implements SourceEvent {
        private static final long serialVersionUID = 1L;
        private final UUID requestId;
        private final long firstFileId;

        /** Replies to the given request. */
        public Response(FileIdRequest request, long firstFileId) {
            this.requestId = request.requestId;
            this.firstFileId = firstFileId;
        }

        /** Returns the ID of the original request. */
        public UUID getRequestId() {
            return requestId;
        }

        /** Returns the first assigned ID or -1 on rejection. */
        public long getFirstFileId() {
            return firstFileId;
        }
    }
}
