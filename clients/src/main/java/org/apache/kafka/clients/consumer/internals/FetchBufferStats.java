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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts for measurements of one {@link FetchBuffer}. They are not metrics of the consumer. A benchmark reads the
 * fields by reflection. All counts start with the consumer and only grow, except the bytes that wait now, the peaks and
 * {@link #nodeQuotas}.
 */
final class FetchBufferStats {

    /** How much of its quota each broker uses, by the ID of the broker, see {@link UndeliveredLimit}. */
    final Map<Integer, NodeQuota> nodeQuotas = new ConcurrentHashMap<>();
    /** How many responses were larger than what the request asked for, because of one large batch. */
    final AtomicLong oversizedResponseCount = new AtomicLong();
    /** By how many bytes these responses were too large. */
    final AtomicLong oversizedResponseBytes = new AtomicLong();
    /** How many fetches of paused partitions were dropped to make room. They are fetched again after a resume. */
    final AtomicLong pausedDropCount = new AtomicLong();
    /** The compressed bytes of these fetches. */
    final AtomicLong pausedDropBytes = new AtomicLong();
    /** How many fetches that could never be returned, such as after a seek, were dropped to make room. */
    final AtomicLong staleDropCount = new AtomicLong();
    /** The compressed bytes of these fetches. */
    final AtomicLong staleDropBytes = new AtomicLong();
    /** How many fetches of paused partitions gave up their decoded records. They are decoded again after a resume. */
    final AtomicLong pausedUndecodeCount = new AtomicLong();
    /** How many decodes a decoder thread ended early because the next record did not fit into the limit. */
    final AtomicLong decodedLimitCount = new AtomicLong();
    /** How often a decoder thread waited because more than half of the room for decoded records was used. */
    final AtomicLong decoderWaitCount = new AtomicLong();
    /** How long the decoder threads waited for that, all together. */
    final AtomicLong decoderWaitNanos = new AtomicLong();
    /** How many responses with records were received. */
    final AtomicLong responseCount = new AtomicLong();
    /** The bytes of the records that the application thread decoded. */
    final AtomicLong applicationDecodedBytes = new AtomicLong();
    /**
     * The compressed bytes of the responses that are not used up yet, plus the estimated memory of the decoded records
     * that wait. A decoder reserves ahead, so while it runs this may be up to 64 KiB too high for each decoder thread.
     */
    final AtomicLong undeliveredBytes = new AtomicLong();
    /** The highest value of {@link #undeliveredBytes} since the last {@link #takeUndeliveredPeakBytes()}. */
    final AtomicLong undeliveredPeakBytes = new AtomicLong();
    /** {@link #undeliveredBytes} plus the most that the requests without a response ask for. The limit is on this. */
    final AtomicLong chargedBytes = new AtomicLong();
    /** The highest value of {@link #chargedBytes} since the start. */
    final AtomicLong chargedPeakBytes = new AtomicLong();

    /** Decoded records that wait. */
    void addDecoded(long bytes) {
        addUndelivered(bytes);
        addCharged(bytes);
    }

    void removeDecoded(long bytes) {
        removeUndelivered(bytes);
        addCharged(-bytes);
    }

    void addCharged(long bytes) {
        raise(chargedPeakBytes, chargedBytes.addAndGet(bytes));
    }

    void addUndelivered(long bytes) {
        raise(undeliveredPeakBytes, undeliveredBytes.addAndGet(bytes));
    }

    void removeUndelivered(long bytes) {
        undeliveredBytes.addAndGet(-bytes);
    }

    private static void raise(AtomicLong peak, long now) {
        if (now > peak.get())
            peak.accumulateAndGet(now, Math::max);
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

    /** What one broker uses. Only {@link UndeliveredLimit} writes it, under its lock. */
    static final class NodeQuota {
        /** The quota when the last fetches were planned. 0 if the broker had no part in it. */
        volatile long quotaBytes;
        /** The responses that are not used up. */
        volatile long usedBytes;
        /** The most that the request without a response asks for. */
        volatile long reservedBytes;
        /** The part of {@link #usedBytes} that is being dropped, but that a decoder thread may still read. */
        volatile long droppingBytes;
        /** The highest sum of {@link #usedBytes} and {@link #reservedBytes} since the start. */
        volatile long peakBytes;
    }
}
