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

import org.apache.kafka.clients.consumer.internals.FetchBufferStats.NodeQuota;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Limits the data that one consumer has asked for or received and that {@code poll()} has not returned yet. Data that
 * does not fit stays on the brokers.
 *
 * <p>The limit has two parts, and each part has its own bound, so together they stay within the limit:
 * <ul>
 *     <li>Decoded records, see {@link DecodedBytesLimit}.</li>
 *     <li>Fetch responses. A response counts with all its records until the last {@link CompletedFetch} of it is
 *         drained, because each of them keeps the whole buffer of the response. A request that is not answered yet
 *         counts with the most bytes that it asks for. This part is divided equally among the brokers, so a broker
 *         that uses up its quota stops only itself.</li>
 * </ul>
 *
 * <p>A request asks for {@code fetch.max.bytes}, but for no more than half of the quota, so the next response fits while the application still reads
 * the last one. A broker gets a fetch only when that much is free, so the consumer does not send many small fetches when
 * it is near the limit. If data of paused partitions, or data that will never be returned, is in the way of a partition
 * that the application wants to read, the application thread drops it, see {@link FetchBuffer#dropDataIfAsked}.
 *
 * <p>There is one exception: a broker returns the first batch even if it is larger than what the request asked for.
 * Otherwise the partition could never go on. {@link FetchBufferStats#oversizedResponseCount} counts these responses.
 *
 * <p>All methods can be called from any thread, but only the network thread plans and reserves fetches.
 */
final class UndeliveredLimit {

    private static final long DEFAULT_LIMIT_BYTES = 128 * 1024 * 1024;
    private static final long MAX_DECODED_BYTES = 32 * 1024 * 1024;

    private final long fetchedBytes;
    private final DecodedBytesLimit decoded;
    private final FetchBufferStats stats = new FetchBufferStats();
    // The responses that are not used up and the requests that are not answered, of all brokers. Guarded by this.
    private long totalBytes;
    private long nextSequence;
    // What the next fetch of each broker asks for, as it was planned last. Guarded by this.
    private int bytesPerFetch;

    /**
     * @param limit the most bytes that wait. With 0 or less there is no limit.
     */
    UndeliveredLimit(long limit) {
        if (limit <= 0) {
            this.fetchedBytes = Long.MAX_VALUE;
            this.decoded = new DecodedBytesLimit(0, stats);
        } else {
            long decodedBytes = Math.max(1, Math.min(MAX_DECODED_BYTES, limit / 3));
            this.decoded = new DecodedBytesLimit(decodedBytes, stats);
            this.fetchedBytes = Math.max(1, limit - decodedBytes);
        }
    }

    /** For measurements the limit can be set with a system property. */
    static UndeliveredLimit fromSystemProperty() {
        return new UndeliveredLimit(Long.getLong("c3x.undeliveredLimitBytes", DEFAULT_LIMIT_BYTES));
    }

    FetchBufferStats stats() {
        return stats;
    }

    /** The part for decoded records. */
    DecodedBytesLimit decoded() {
        return decoded;
    }

    /**
     * Starts to plan the next fetches.
     *
     * @param brokers the brokers of the partitions that can be fetched
     * @param fetchMaxBytes the most bytes that the application allows for one fetch
     */
    synchronized Plan plan(Set<Integer> brokers, int fetchMaxBytes) {
        Set<Integer> all = new HashSet<>(brokers);
        stats.nodeQuotas.forEach((node, use) -> {
            if (use.usedBytes + use.reservedBytes > 0)
                all.add(node);
        });
        // At least 1, because a fetch for 0 bytes would always fit. The broker returns one batch in any case.
        long quota = Math.max(1, fetchedBytes / Math.max(1, all.size()));
        bytesPerFetch = (int) Math.max(1, Math.min(quota / 2, fetchMaxBytes));
        all.forEach(this::use);
        stats.nodeQuotas.forEach((node, use) -> use.quotaBytes = all.contains(node) ? quota : 0);
        return new Plan();
    }

    /** Counts a request that is about to be sent. */
    synchronized void reserve(int node, int maxBytes) {
        use(node).reservedBytes += maxBytes;
        add(node, maxBytes);
    }

    /** Called when a request ends in any way. It does nothing if the response was counted with {@link #received}. */
    synchronized void cancelReservation(int node) {
        NodeQuota use = use(node);
        long reserved = use.reservedBytes;
        use.reservedBytes = 0;
        add(node, -reserved);
    }

    /**
     * Counts a response in place of its request.
     *
     * @param parts how many {@link CompletedFetch}es are made from it. Each calls {@link FetchedResponse#release()}.
     */
    synchronized FetchedResponse received(int node, long bytes, int parts) {
        NodeQuota use = use(node);
        long reserved = use.reservedBytes;
        if (reserved > 0 && bytes > reserved) {
            stats.oversizedResponseCount.incrementAndGet();
            stats.oversizedResponseBytes.addAndGet(bytes - reserved);
        }
        use.reservedBytes = 0;
        use.usedBytes += bytes;
        if (bytes > 0)
            stats.responseCount.incrementAndGet();
        add(node, bytes - reserved);
        stats.addUndelivered(bytes);
        return new FetchedResponse(this, node, bytes, nextSequence++, parts);
    }

    /** Called once for each response, when nothing keeps it any more. */
    synchronized void released(FetchedResponse response) {
        NodeQuota use = use(response.node);
        use.usedBytes -= response.bytes;
        if (response.dropping)
            use.droppingBytes -= response.bytes;
        add(response.node, -response.bytes);
        stats.removeUndelivered(response.bytes);
    }

    private NodeQuota use(int node) {
        return stats.nodeQuotas.computeIfAbsent(node, n -> new NodeQuota());
    }

    private void add(int node, long bytes) {
        totalBytes += bytes;
        NodeQuota use = use(node);
        use.peakBytes = Math.max(use.peakBytes, use.usedBytes + use.reservedBytes);
        stats.addCharged(bytes);
    }

    /** Returns what must be freed before these brokers get a fetch. Data that is being dropped already counts as free. */
    synchronized MissingRoom missingRoom(Set<Integer> brokers) {
        MissingRoom missing = new MissingRoom();
        long free = fetchedBytes - totalBytes;
        for (Map.Entry<Integer, NodeQuota> entry : stats.nodeQuotas.entrySet()) {
            NodeQuota use = entry.getValue();
            free += use.droppingBytes;
            missing.overQuota.put(entry.getKey(), use.usedBytes - use.droppingBytes - use.quotaBytes);
        }
        for (int node : brokers) {
            NodeQuota use = use(node);
            missing.ofQuota.put(node, bytesPerFetch - freeOfQuota(use) - use.droppingBytes);
        }
        missing.ofTotal = (long) bytesPerFetch * brokers.size() - free;
        return missing;
    }

    /**
     * The room that brokers need for their next fetch. A broker needs room in its own quota, and all of them together need
     * room in the total. Room in the total can come from every broker that uses more than its quota, which happens when
     * the number of brokers has grown. It only goes down when data is chosen, because not all data can be dropped.
     */
    static final class MissingRoom {
        private final Map<Integer, Long> ofQuota = new HashMap<>();
        private final Map<Integer, Long> overQuota = new HashMap<>();
        private long ofTotal;

        /** Whether data of this broker must be freed for a fetch to the same broker. */
        boolean inQuotaOf(int node) {
            return ofQuota.getOrDefault(node, 0L) > 0;
        }

        /** Whether data of this broker is in the way of a fetch to another broker. */
        boolean inTotalBecauseOf(int node) {
            return ofTotal > 0 && overQuota.getOrDefault(node, 0L) > 0;
        }

        void freed(FetchedResponse response) {
            ofQuota.computeIfPresent(response.node, (node, bytes) -> bytes - response.bytes);
            overQuota.computeIfPresent(response.node, (node, bytes) -> bytes - response.bytes);
            ofTotal -= response.bytes;
        }
    }

    /** Called when all parts of the response are being dropped. A decoder thread may keep it for a moment. */
    synchronized void dropping(FetchedResponse response) {
        if (!response.dropping) {
            response.dropping = true;
            use(response.node).droppingBytes += response.bytes;
        }
    }

    private static long freeOfQuota(NodeQuota use) {
        return use.quotaBytes - use.usedBytes - use.reservedBytes;
    }

    /** The fetches that the network thread is about to send in one go. */
    final class Plan {
        private long plannedBytes;

        /**
         * @return the most bytes that the next fetch of the broker asks for, or 0 if it gets no fetch now
         */
        int maxBytes(int node) {
            synchronized (UndeliveredLimit.this) {
                long free = Math.min(freeOfQuota(use(node)), fetchedBytes - totalBytes - plannedBytes);
                if (free < bytesPerFetch)
                    return 0;
                plannedBytes += bytesPerFetch;
                return bytesPerFetch;
            }
        }
    }
}
