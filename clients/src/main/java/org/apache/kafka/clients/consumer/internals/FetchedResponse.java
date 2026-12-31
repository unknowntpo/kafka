/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.clients.consumer.internals;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * One fetch response, as {@link UndeliveredLimit} counts it. The {@link CompletedFetch}es that are made from it are its
 * parts. All of them point into one buffer, so the response counts until the last part is released.
 */
final class FetchedResponse {

    final int node;
    final long bytes;
    /** Responses that were received later have a larger number. */
    final long sequence;
    private final UndeliveredLimit limit;
    private final AtomicInteger parts;
    /** True if its parts are being dropped to make room. Guarded by the limit. */
    boolean dropping;

    FetchedResponse(UndeliveredLimit limit, int node, long bytes, long sequence, int parts) {
        this.limit = limit;
        this.node = node;
        this.bytes = bytes;
        this.sequence = sequence;
        this.parts = new AtomicInteger(parts);
    }

    int partsLeft() {
        return parts.get();
    }

    /** Called once by each part, on any thread, when the part does not read the response any more. */
    void release() {
        if (parts.decrementAndGet() == 0)
            limit.released(this);
    }
}
