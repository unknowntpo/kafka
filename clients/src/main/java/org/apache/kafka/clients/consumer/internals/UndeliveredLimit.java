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

/**
 * Limits the data that one consumer has received and that {@code poll()} has not returned yet.
 *
 * <p>The limit has two parts, and each part has its own bound, so together they stay within the limit:
 * <ul>
 *     <li>Decoded records, see {@link DecodedBytesLimit}.</li>
 *     <li>Fetched records as they came from the brokers. This part is divided equally among the brokers, so a broker
 *         that uses up its quota stops only itself. A request asks for no more than what is left of the quota, so the
 *         response fits too.</li>
 * </ul>
 *
 * <p>More data than the limit can wait in these cases:
 * <ul>
 *     <li>Data of paused partitions uses up the quota of a broker, see {@link #maxBytesBesidePausedData}.</li>
 *     <li>A broker returns the first batch even if it is larger than what the request asked for.</li>
 *     <li>The number of brokers grows, so that the quotas get smaller than the data that is already there.</li>
 * </ul>
 * The limit counts the bytes of the records. The objects of the records, the decompression buffers, and a response
 * buffer that is kept because of a small part of it, are not counted.
 */
final class UndeliveredLimit {

    private static final long DEFAULT_LIMIT_BYTES = 128 * 1024 * 1024;
    private static final long MAX_DECODED_BYTES = 32 * 1024 * 1024;

    private final long fetchedBytes;
    private final long decodedBytes;

    /**
     * @param limit the most bytes that wait. With 0 or less there is no limit.
     */
    UndeliveredLimit(long limit) {
        if (limit <= 0) {
            this.fetchedBytes = Long.MAX_VALUE;
            this.decodedBytes = Long.MAX_VALUE;
        } else {
            this.decodedBytes = Math.max(1, Math.min(MAX_DECODED_BYTES, limit / 3));
            this.fetchedBytes = limit - decodedBytes;
        }
    }

    /** For measurements the limit can be set with a system property. */
    static UndeliveredLimit fromSystemProperty() {
        return new UndeliveredLimit(Long.getLong("c3x.undeliveredLimitBytes", DEFAULT_LIMIT_BYTES));
    }

    /** The most bytes of decoded records. */
    long decodedBytes() {
        return decodedBytes;
    }

    /** The most bytes of fetched records of one broker, if data of this number of brokers is fetched or waits. */
    long quotaPerNode(int nodes) {
        return fetchedBytes / Math.max(1, nodes);
    }

    /**
     * Decides whether a broker gets the next fetch. It gets one when at least half of its quota is free. With less
     * room the consumer would send many small fetches.
     *
     * @param quota the quota of the broker
     * @param used the bytes from this broker that wait, including those of paused partitions
     * @param hasDeliverableData true if some of its data can be returned by {@code poll()}, so that waiting frees room
     * @return the most bytes that the fetch may ask for, or 0 if the broker gets no fetch now
     */
    int maxBytes(long quota, long used, boolean hasDeliverableData, FetchConfig fetchConfig, FetchBufferStats stats) {
        if (used <= quota / 2)
            return (int) Math.max(1, Math.min(quota - used, fetchConfig.maxBytes));
        return hasDeliverableData ? 0 : maxBytesBesidePausedData(quota - used, fetchConfig, stats);
    }

    /**
     * Only data of paused partitions waits, and it uses more than half of the quota. The application may never resume
     * them, so without a fetch the other partitions of the broker would get no data any more. They get a small fetch,
     * even if the consumer then holds more than the limit. The next one is sent only after this data was returned.
     *
     * <p>This is the only place that decides what happens when paused data is in the way.
     */
    private static int maxBytesBesidePausedData(long room, FetchConfig fetchConfig, FetchBufferStats stats) {
        int small = Math.max(1, Math.min(fetchConfig.fetchSize, fetchConfig.maxBytes));
        if (room >= small)
            return (int) Math.min(room, fetchConfig.maxBytes);
        stats.fetchesBeyondLimitCount.incrementAndGet();
        return small;
    }
}
