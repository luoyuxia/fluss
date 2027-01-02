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

import org.apache.fluss.client.tiering.TieringSplit;
import org.apache.fluss.flink.tiering.event.FileIdRequest;

import org.apache.flink.api.connector.source.SourceEvent;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** Bridges the split fetcher and the source reader mailbox for file ID reservations. */
final class FileIdRequester {
    private final Consumer<SourceEvent> send;
    private final ConcurrentMap<UUID, CompletableFuture<Long>> pending = new ConcurrentHashMap<>();
    private volatile boolean closed;

    FileIdRequester(Consumer<SourceEvent> send) {
        this.send = send;
    }

    long reserve(TieringSplit split, int count) throws IOException {
        if (count == 0) {
            return 0L;
        }
        FileIdRequest request = new FileIdRequest(split, count);
        CompletableFuture<Long> response = new CompletableFuture<>();
        pending.put(request.getRequestId(), response);
        try {
            if (closed) {
                throw new IOException("File ID requester is closed.");
            }
            send.accept(request);
            long first = response.get(60, TimeUnit.SECONDS);
            if (first < 0) {
                throw new IOException("File ID reservation rejected for " + split.getTableBucket());
            }
            return first;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while reserving file IDs.", ex);
        } catch (TimeoutException | ExecutionException ex) {
            throw new IOException("Failed to reserve file IDs for " + split.getTableBucket(), ex);
        } finally {
            pending.remove(request.getRequestId());
        }
    }

    // Complete directly in the mailbox. The fetcher cannot process another task while waiting.
    void complete(FileIdRequest.Response response) {
        CompletableFuture<Long> future = pending.get(response.getRequestId());
        if (future != null) {
            future.complete(response.getFirstFileId());
        }
    }

    void close() {
        closed = true;
        pending.values().forEach(f -> f.completeExceptionally(new IOException("Reader closed.")));
    }
}
