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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.flink.tiering.event.FileIdRequest;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for file ID requests between the split fetcher and the reader mailbox. */
class FileIdRequesterTest {

    private final TieringLogSplit split =
            new TieringLogSplit(
                    TablePath.of("db", "orders"), new TableBucket(1L, 0), null, 0, 1, 1);
    private final BlockingQueue<FileIdRequest> requests = new LinkedBlockingQueue<>();
    private final FileIdRequester requester =
            new FileIdRequester(event -> requests.add((FileIdRequest) event));

    @Test
    void testOnlyMatchingResponseCompletesReservation() throws Exception {
        assertThat(requester.reserve(split, 0)).isZero();
        assertThat(requests).isEmpty();
        FutureTask<Long> result = reserve();
        try {
            FileIdRequest request = requests.poll(10, TimeUnit.SECONDS);
            assertThat(request).isNotNull();
            assertThat(request.getCount()).isEqualTo(2);
            requester.complete(new FileIdRequest.Response(new FileIdRequest(split, 2), 2L));
            requester.complete(new FileIdRequest.Response(request, 17L));
            assertThat(result.get(10, TimeUnit.SECONDS)).isEqualTo(17L);
        } finally {
            requester.close();
        }
    }

    @Test
    void testCloseUnblocksWaitingFetcher() throws Exception {
        FutureTask<Long> result = reserve();
        try {
            assertThat(requests.poll(10, TimeUnit.SECONDS)).isNotNull();
        } finally {
            requester.close();
        }
        assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(IOException.class);
        assertThatThrownBy(() -> requester.reserve(split, 1)).isInstanceOf(IOException.class);
    }

    private FutureTask<Long> reserve() {
        FutureTask<Long> result = new FutureTask<>(() -> requester.reserve(split, 2));
        new Thread(result, "file-id-fetcher").start();
        return result;
    }
}
