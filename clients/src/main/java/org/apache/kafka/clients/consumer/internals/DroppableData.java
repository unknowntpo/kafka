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

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.protocol.Errors;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Chooses which buffered data {@link FetchBuffer} drops, so that a partition that the application wants to read gets
 * room. It looks at the state of the partitions at one moment.
 *
 * <p>Stale data goes first. It will never be returned, for example after a seek or a rebalance. All of it is dropped if a
 * partition waits for room, or if stale data is in front of a partition that the application wants to read.
 *
 * <p>Data of paused partitions is dropped only as far as it is needed. A response is freed only as a whole, so only
 * responses are chosen of which nothing but stale data and data of paused partitions is left. The oldest one is dropped
 * first. Data that was already dropped once, and of which nothing was returned since, is dropped last, and then the
 * newest first. So when the application resumes many partitions in turn, the data that has waited longest is still there
 * when its turn comes. Otherwise each partition could lose its data again before the application reads it.
 *
 * <p>No paused data is dropped for a broker that has data the application can read. Reading it makes room too.
 */
final class DroppableData {

    private final ConsumerSubscriptionState subscriptions;
    private final Set<TopicPartition> droppedPartitions;
    private final Map<FetchedResponse, List<CompletedFetch>> byResponse = new HashMap<>();
    private final Set<CompletedFetch> stale;
    private final Set<Integer> readableBrokers = new HashSet<>();
    private boolean staleInFront;

    /**
     * @param fetches all buffered data in the order in which the application gets it
     * @param droppedPartitions the partitions whose data was dropped, and of which nothing was returned since
     */
    DroppableData(List<CompletedFetch> fetches, ConsumerSubscriptionState subscriptions, Set<TopicPartition> droppedPartitions) {
        this.subscriptions = subscriptions;
        this.droppedPartitions = droppedPartitions;
        this.stale = staleData(fetches, subscriptions);
        for (CompletedFetch fetch : fetches) {
            byResponse.computeIfAbsent(fetch.response(), r -> new ArrayList<>()).add(fetch);
            if (!subscriptions.isFetchable(fetch.partition))
                continue;
            if (isStale(fetch))
                staleInFront = true;
            else
                readableBrokers.add(fetch.response().node);
        }
    }

    boolean isStale(CompletedFetch fetch) {
        return stale.contains(fetch);
    }

    /**
     * Returns the data that will never be returned: its partition is not assigned any more or has no position, or the
     * data does not continue from the position or from the data before it.
     */
    private static Set<CompletedFetch> staleData(List<CompletedFetch> fetches, ConsumerSubscriptionState subscriptions) {
        Set<CompletedFetch> stale = new HashSet<>();
        Map<TopicPartition, Long> nextOffsets = new HashMap<>();
        for (CompletedFetch fetch : fetches) {
            // An error is handled when the application reaches it.
            if (fetch.partitionData.errorCode() != Errors.NONE.code() && subscriptions.isAssigned(fetch.partition))
                continue;
            long nextOffset = nextOffsets.computeIfAbsent(fetch.partition, tp -> {
                ConsumerSubscriptionState.FetchPosition position = subscriptions.positionOrNull(tp);
                return position == null ? -1 : position.offset;
            });
            if (fetch.nextFetchOffset() == nextOffset)
                nextOffsets.put(fetch.partition, fetch.prefetchOffset);
            else
                stale.add(fetch);
        }
        return stale;
    }

    /**
     * @param waitingForRoom the partitions that got no fetch because there is no room, by their broker
     */
    Set<CompletedFetch> choose(Map<Integer, Set<TopicPartition>> waitingForRoom, UndeliveredLimit limit) {
        Set<Integer> brokers = new HashSet<>();
        waitingForRoom.forEach((node, partitions) -> {
            if (partitions.stream().anyMatch(subscriptions::isFetchable))
                brokers.add(node);
        });
        if (brokers.isEmpty() && !staleInFront)
            return Set.of();
        Set<CompletedFetch> toDrop = new LinkedHashSet<>(stale);
        brokers.removeAll(readableBrokers);
        if (!brokers.isEmpty())
            choosePausedData(limit.missingRoom(brokers), toDrop);
        return toDrop;
    }

    private void choosePausedData(UndeliveredLimit.MissingRoom missing, Set<CompletedFetch> toDrop) {
        List<FetchedResponse> candidates = new ArrayList<>();
        Set<FetchedResponse> droppedBefore = new HashSet<>();
        byResponse.forEach((response, fetches) -> {
            if (fetches.size() != response.partsLeft())
                return;
            if (stale.containsAll(fetches)) {
                missing.freed(response);
            } else if (!readableBrokers.contains(response.node) && fetches.stream().allMatch(this::isStaleOrPaused)) {
                candidates.add(response);
                if (fetches.stream().anyMatch(fetch -> !isStale(fetch) && droppedPartitions.contains(fetch.partition)))
                    droppedBefore.add(response);
            }
        });
        candidates.sort(Comparator.comparing((FetchedResponse response) -> droppedBefore.contains(response))
                .thenComparingLong(response -> droppedBefore.contains(response) ? -response.sequence : response.sequence));

        for (FetchedResponse response : chooseResponses(candidates, missing)) {
            for (CompletedFetch fetch : byResponse.get(response)) {
                toDrop.add(fetch);
                if (!isStale(fetch))
                    addLaterData(fetch, toDrop);
            }
        }
    }

    private static Set<FetchedResponse> chooseResponses(List<FetchedResponse> candidates, UndeliveredLimit.MissingRoom missing) {
        // Room in the quota of a broker is also room in the total, so it comes first.
        Set<FetchedResponse> chosen = new HashSet<>();
        for (FetchedResponse response : candidates) {
            if (missing.inQuotaOf(response.node)) {
                missing.freed(response);
                chosen.add(response);
            }
        }
        for (FetchedResponse response : candidates) {
            if (!chosen.contains(response) && missing.inTotalBecauseOf(response.node)) {
                missing.freed(response);
                chosen.add(response);
            }
        }
        return chosen;
    }

    private boolean isStaleOrPaused(CompletedFetch fetch) {
        return isStale(fetch) || subscriptions.isPaused(fetch.partition);
    }

    /** Later data of the partition does not continue from its position any more. */
    private void addLaterData(CompletedFetch dropped, Set<CompletedFetch> toDrop) {
        byResponse.forEach((response, fetches) -> {
            if (response.sequence > dropped.response().sequence)
                fetches.stream().filter(fetch -> fetch.partition.equals(dropped.partition)).forEach(toDrop::add);
        });
    }
}
