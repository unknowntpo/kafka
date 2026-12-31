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

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts for measurements of one {@link FetchBuffer}. They change nothing in how data is fetched or decoded, and they
 * are not metrics of the consumer. A benchmark reads the fields by reflection. All counts start with the consumer and
 * only grow, except {@link #undeliveredBytes} and {@link #undeliveredPeakBytes}.
 *
 * <p>Decoded bytes are counted as in {@link DecodedBytesLimit}: the size of the records in the uncompressed batch.
 */
final class FetchBufferStats {

    /** How many fetches did not get into the queue of the decoder threads because it was full. */
    final AtomicLong queueFullCount = new AtomicLong();
    /** How many decodes a decoder thread ended early because the next record did not fit into the limit. */
    final AtomicLong decodedLimitCount = new AtomicLong();
    /** The bytes of the records that the application thread decoded. */
    final AtomicLong applicationDecodedBytes = new AtomicLong();
    /**
     * The compressed bytes of the fetches that are not used up yet, plus the bytes that are reserved for decoded
     * records. A decoder reserves ahead, so while it runs this may be up to 64 KiB too high for each decoder thread.
     */
    final AtomicLong undeliveredBytes = new AtomicLong();
    /** The highest value of {@link #undeliveredBytes} since the last {@link #takeUndeliveredPeakBytes()}. */
    final AtomicLong undeliveredPeakBytes = new AtomicLong();

    void addUndelivered(long bytes) {
        long now = undeliveredBytes.addAndGet(bytes);
        if (now > undeliveredPeakBytes.get())
            undeliveredPeakBytes.accumulateAndGet(now, Math::max);
    }

    void removeUndelivered(long bytes) {
        undeliveredBytes.addAndGet(-bytes);
    }

    /**
     * Returns the peak and starts a new one at the current value, so that each period of a measurement has its own.
     */
    long takeUndeliveredPeakBytes() {
        long peak = undeliveredPeakBytes.getAndSet(0);
        // what is there now also counts for the next period
        undeliveredPeakBytes.accumulateAndGet(undeliveredBytes.get(), Math::max);
        return peak;
    }

    /** The compressed bytes of one fetch. They are added once and removed once, whatever thread drains the fetch. */
    static final class BufferedFetch {
        final FetchBufferStats stats;
        private final int bytes;
        private final AtomicBoolean removed = new AtomicBoolean();

        BufferedFetch(FetchBufferStats stats, int bytes) {
            this.stats = stats;
            this.bytes = bytes;
            stats.addUndelivered(bytes);
        }

        void remove() {
            if (removed.compareAndSet(false, true))
                stats.removeUndelivered(bytes);
        }
    }
}
