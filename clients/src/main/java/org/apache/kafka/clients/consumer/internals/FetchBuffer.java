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
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.internals.IdempotentCloser;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.LogContext;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * {@code FetchBuffer} buffers up {@link CompletedFetch the results} from the broker responses as they are received.
 * It is essentially a wrapper around a {@link java.util.Queue} of {@link CompletedFetch}. There is at most one
 * {@link CompletedFetch} per partition in the queue.
 *
 * <p/>
 *
 * <em>Note</em>: this class is thread-safe with the intention that {@link CompletedFetch the data} will be
 * "produced" by a background thread and consumed by the application thread.
 */
public class FetchBuffer implements AutoCloseable {

    private final Logger log;
    private final ConcurrentLinkedQueue<CompletedFetch> completedFetches;
    private final Lock lock;
    private final Condition blockingCondition;
    private final IdempotentCloser idempotentCloser = new IdempotentCloser();

    private final AtomicBoolean wokenup = new AtomicBoolean(false);

    private CompletedFetch nextInLineFetch;

    private final UndeliveredLimit limit;
    // The partitions that wait for room, by broker, see askToDropData. Null if there is nothing to drop.
    private volatile Map<Integer, Set<TopicPartition>> waitingForRoom;
    // Partitions whose data was dropped to make room, and of which no record was returned since
    private final Set<TopicPartition> droppedPartitions = ConcurrentHashMap.newKeySet();

    // Partitions whose buffered data was found stale by the application thread. No prefetch is sent for them
    // until a fetch has been sent from the consumed position again.
    private final Set<TopicPartition> prefetchInvalidated = ConcurrentHashMap.newKeySet();

    /** A summary of the buffered data of one partition. It decides whether and where a prefetch is sent. */
    static final class BufferedState {
        /** Where the first data starts. If this is not the position of the partition, the data is stale. */
        long firstOffset;
        long prefetchOffset;
        long bytes;
        boolean eligible = true;
    }

    /**
     * Returns a summary of the data that is buffered and not yet consumed, for each partition that has such data.
     */
    Map<TopicPartition, BufferedState> bufferedStates() {
        try {
            lock.lock();
            final Map<TopicPartition, BufferedState> states = new HashMap<>();
            unconsumedFetches().forEach(cf -> addBufferedState(states, cf));
            return states;
        } finally {
            lock.unlock();
        }
    }

    private void addBufferedState(Map<TopicPartition, BufferedState> states, CompletedFetch cf) {
        BufferedState state = states.computeIfAbsent(cf.partition, tp -> {
            BufferedState first = new BufferedState();
            first.firstOffset = cf.nextFetchOffset();
            return first;
        });
        state.prefetchOffset = Math.max(state.prefetchOffset, cf.prefetchOffset);
        state.bytes += cf.sizeInBytes;
        if (!cf.prefetchEligible || prefetchInvalidated.contains(cf.partition))
            state.eligible = false;
    }

    /**
     * Stops prefetches for the partition, because its buffered data does not continue from the consumed position.
     */
    void invalidatePrefetch(TopicPartition partition) {
        prefetchInvalidated.add(partition);
    }

    /**
     * Allows prefetches for the partition again. It is called when a fetch is sent from the consumed position.
     */
    void clearPrefetchInvalidated(TopicPartition partition) {
        prefetchInvalidated.remove(partition);
    }

    /**
     * Asks the application thread to drop data the next time it collects records, so that the network thread can send
     * more fetches. That is stale data, which will never be returned, for example after a seek or a rebalance, and data
     * of paused partitions if a partition that the application wants to read has no room for its data. Only the
     * application thread can drop the data, because it may have open streams of these fetches.
     *
     * <p>Each call replaces the one before, because it is about the fetches that were planned last.
     *
     * @param waitingForRoom the partitions that got no fetch because there is no room, by their broker
     * @param staleInFront whether stale data is in front of a partition that the application wants to read
     * @return true if there is data that can be dropped, so that it is worth to wake up the application thread
     */
    boolean askToDropData(Map<Integer, Set<TopicPartition>> waitingForRoom, boolean staleInFront, ConsumerSubscriptionState subscriptions) {
        if (waitingForRoom.isEmpty() && !staleInFront) {
            this.waitingForRoom = null;
            return false;
        }
        try {
            lock.lock();
            Set<CompletedFetch> toDrop = dataToDrop(waitingForRoom, subscriptions);
            this.waitingForRoom = toDrop.isEmpty() ? null : waitingForRoom;
            return !toDrop.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drops data if the network thread asked for it. What is dropped is decided here, because since then the application
     * may have paused or resumed partitions, and other data may have made room. The partitions fetch the data again from
     * their position after they are resumed. This is the only place that drops data to make room. Called on the
     * application thread.
     */
    void dropDataIfAsked(ConsumerSubscriptionState subscriptions) {
        Map<Integer, Set<TopicPartition>> asked = waitingForRoom;
        if (asked == null)
            return;
        Set<CompletedFetch> toDrop;
        Set<CompletedFetch> stale;
        try {
            lock.lock();
            toDrop = dataToDrop(asked, subscriptions);
            waitingForRoom = null;
            stale = staleData(unconsumedFetches(), subscriptions);
            completedFetches.removeIf(toDrop::contains);
            if (nextInLineFetch != null && toDrop.contains(nextInLineFetch))
                nextInLineFetch = null;
            // Before the lock is released, so that the network thread does not ask for more in place of this data.
            Map<FetchedResponse, Integer> dropped = new HashMap<>();
            toDrop.forEach(fetch -> dropped.merge(fetch.response(), 1, Integer::sum));
            dropped.forEach((response, parts) -> {
                if (parts == response.partsLeft())
                    limit.dropping(response);
            });
        } finally {
            lock.unlock();
        }
        for (CompletedFetch fetch : toDrop) {
            log.debug("Dropping {} bytes of partition {} to make room", fetch.sizeInBytes, fetch.partition);
            if (stale.contains(fetch)) {
                invalidatePrefetch(fetch.partition);
                stats().staleDropCount.incrementAndGet();
                stats().staleDropBytes.addAndGet(fetch.sizeInBytes);
            } else {
                droppedPartitions.add(fetch.partition);
                stats().pausedDropCount.incrementAndGet();
                stats().pausedDropBytes.addAndGet(fetch.sizeInBytes);
            }
            fetch.drain();
        }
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
     * Chooses the data to drop. All stale data is chosen if a partition waits for room, or if stale data is in front of
     * a partition that the application wants to read. Data of paused partitions is chosen only as far as it is needed.
     *
     * <p>A response is freed only as a whole, so only responses are chosen of which nothing but stale data and data of
     * paused partitions is left. The oldest one is dropped first.
     *
     * <p>Data that was already dropped once, and of which nothing was returned since, is dropped last, and then the
     * newest first. So when the application resumes many partitions in turn, the data that has waited longest is still
     * there when its turn comes. Otherwise each partition could lose its data again before the application reads it.
     *
     * <p>No paused data is dropped for a broker that has data the application can read. Reading it makes room too.
     */
    private Set<CompletedFetch> dataToDrop(Map<Integer, Set<TopicPartition>> waitingForRoom, ConsumerSubscriptionState subscriptions) {
        List<CompletedFetch> all = unconsumedFetches();
        if (all.isEmpty())
            return Set.of();
        Set<CompletedFetch> stale = staleData(all, subscriptions);
        Map<FetchedResponse, List<CompletedFetch>> byResponse = new HashMap<>();
        Set<Integer> brokers = new HashSet<>();
        waitingForRoom.forEach((node, partitions) -> {
            if (partitions.stream().anyMatch(subscriptions::isFetchable))
                brokers.add(node);
        });
        Set<Integer> readableBrokers = new HashSet<>();
        boolean staleInFront = false;
        for (CompletedFetch fetch : all) {
            byResponse.computeIfAbsent(fetch.response(), r -> new ArrayList<>()).add(fetch);
            if (subscriptions.isFetchable(fetch.partition)) {
                if (stale.contains(fetch))
                    staleInFront = true;
                else
                    readableBrokers.add(fetch.response().node);
            }
        }
        if (brokers.isEmpty() && !staleInFront)
            return Set.of();

        Set<CompletedFetch> toDrop = new LinkedHashSet<>(stale);
        Map<Integer, Long> freedByStale = new HashMap<>();
        List<FetchedResponse> candidates = new ArrayList<>();
        Set<FetchedResponse> droppedBefore = new HashSet<>();
        byResponse.forEach((response, fetches) -> {
            if (fetches.size() != response.partsLeft())
                return;
            List<CompletedFetch> current = new ArrayList<>(fetches);
            current.removeAll(stale);
            if (current.isEmpty()) {
                freedByStale.merge(response.node, response.bytes, Long::sum);
            } else if (!readableBrokers.contains(response.node) && current.stream().allMatch(fetch -> subscriptions.isPaused(fetch.partition))) {
                candidates.add(response);
                if (current.stream().anyMatch(fetch -> droppedPartitions.contains(fetch.partition)))
                    droppedBefore.add(response);
            }
        });
        brokers.removeAll(readableBrokers);
        if (brokers.isEmpty() || candidates.isEmpty())
            return toDrop;
        candidates.sort(Comparator.comparing((FetchedResponse response) -> droppedBefore.contains(response))
                .thenComparingLong(response -> droppedBefore.contains(response) ? -response.sequence : response.sequence));

        Map<Integer, Long> missing = limit.bytesToFree(brokers);
        freedByStale.forEach((node, bytes) -> missing.computeIfPresent(node, (n, left) -> left - bytes));
        for (FetchedResponse response : candidates) {
            if (missing.getOrDefault(response.node, 0L) <= 0)
                continue;
            missing.merge(response.node, -response.bytes, Long::sum);
            for (CompletedFetch fetch : byResponse.get(response)) {
                toDrop.add(fetch);
                // Later data of the partition does not continue from its position any more.
                byResponse.forEach((later, fetches) -> {
                    if (later.sequence > response.sequence)
                        fetches.stream().filter(other -> other.partition.equals(fetch.partition)).forEach(toDrop::add);
                });
            }
        }
        return toDrop;
    }

    /** Called when records of the partition are returned to the application. */
    void recordsReturned(TopicPartition partition) {
        if (!droppedPartitions.isEmpty())
            droppedPartitions.remove(partition);
    }

    // Called with the lock. The next fetch in line comes first. For a moment the collector has it at the head of the
    // queue too, but it is returned once.
    private List<CompletedFetch> unconsumedFetches() {
        List<CompletedFetch> fetches = new ArrayList<>();
        final CompletedFetch next = nextInLineFetch;
        if (next != null && !next.isConsumed())
            fetches.add(next);
        completedFetches.forEach(cf -> {
            if (cf != next)
                fetches.add(cf);
        });
        return fetches;
    }

    /**
     * Returns whether the application thread can go on with the buffered data of the given partitions now. It cannot
     * while a decoder thread works on the next fetch. The end of that decode wakes up the buffer.
     */
    boolean hasReadyFetch(Predicate<TopicPartition> isFetchable) {
        try {
            lock.lock();
            if (nextInLineFetch != null && !nextInLineFetch.isConsumed() && isFetchable.test(nextInLineFetch.partition))
                return true;
            for (CompletedFetch completedFetch : completedFetches) {
                if (isFetchable.test(completedFetch.partition))
                    return !completedFetch.isBeingDecoded();
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    public FetchBuffer(final LogContext logContext) {
        this(logContext, UndeliveredLimit.fromSystemProperty());
    }

    FetchBuffer(final LogContext logContext, final UndeliveredLimit limit) {
        this.limit = limit;
        this.log = logContext.logger(FetchBuffer.class);
        this.completedFetches = new ConcurrentLinkedQueue<>();
        this.lock = new ReentrantLock();
        this.blockingCondition = lock.newCondition();
    }

    /**
     * Returns {@code true} if there are no completed fetches pending to return to the user.
     *
     * @return {@code true} if the buffer is empty, {@code false} otherwise
     */
    boolean isEmpty() {
        try {
            lock.lock();
            return completedFetches.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Return whether we have any completed fetches pending return to the user. This method is thread-safe. Has
     * visibility for testing.
     *
     * @return {@code true} if there are completed fetches that match the {@link Predicate}, {@code false} otherwise
     */
    boolean hasCompletedFetches(Predicate<CompletedFetch> predicate) {
        try {
            lock.lock();
            return completedFetches.stream().anyMatch(predicate);
        } finally {
            lock.unlock();
        }
    }

    // Told about each fetch that add() buffers, after it is buffered. Null if nobody listens.
    private volatile Consumer<CompletedFetch> addListener;

    void add(CompletedFetch completedFetch) {
        addAll(List.of(completedFetch));
        Consumer<CompletedFetch> listener = addListener;
        if (listener != null)
            listener.accept(completedFetch);
    }

    /**
     * Sets the listener that is told about each newly received fetch that {@link #add(CompletedFetch)} buffers. It
     * is called on the thread that adds the fetch, without a lock. Fetches that {@link #putBack(Collection)} puts
     * back, such as those of paused partitions, are not new and the listener is not told about them.
     */
    void setAddListener(Consumer<CompletedFetch> listener) {
        this.addListener = listener;
    }

    void addAll(Collection<CompletedFetch> completedFetches) {
        if (completedFetches == null || completedFetches.isEmpty())
            return;

        try {
            lock.lock();
            completedFetches.forEach(cf -> cf.countIn(limit));
            this.completedFetches.addAll(completedFetches);
            wokenup.set(true);
            blockingCondition.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Puts fetches that were taken out of the buffer back in front of it, in the given order.
     * They are not new data, so this does not wake up {@link #awaitWakeup(Timer)}. It keeps an earlier wakeup.
     */
    void putBack(Collection<CompletedFetch> takenFetches) {
        if (takenFetches.isEmpty())
            return;

        try {
            lock.lock();
            List<CompletedFetch> laterFetches = new ArrayList<>(completedFetches);
            completedFetches.clear();
            // the partition may have been unassigned in the meantime
            takenFetches.stream().filter(cf -> !cf.isConsumed()).forEach(completedFetches::add);
            completedFetches.addAll(laterFetches);
        } finally {
            lock.unlock();
        }
    }

    UndeliveredLimit limit() {
        return limit;
    }

    /** Whether so many decoded records wait that the decoder threads do not start on another fetch. */
    boolean needsDecodedRoom() {
        return !limit.decoded().hasRoom();
    }

    FetchBufferStats stats() {
        return limit.stats();
    }

    CompletedFetch nextInLineFetch() {
        try {
            lock.lock();
            return nextInLineFetch;
        } finally {
            lock.unlock();
        }
    }

    void setNextInLineFetch(CompletedFetch nextInLineFetch) {
        try {
            lock.lock();
            this.nextInLineFetch = nextInLineFetch;
        } finally {
            lock.unlock();
        }
    }

    CompletedFetch peek() {
        try {
            lock.lock();
            return completedFetches.peek();
        } finally {
            lock.unlock();
        }
    }

    CompletedFetch poll() {
        try {
            lock.lock();
            return completedFetches.poll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Allows the caller to await a response from the broker for requested data. The method will block, returning only
     * under one of the following conditions:
     *
     * <ol>
     *     <li>The buffer was already woken</li>
     *     <li>The buffer was woken during the wait</li>
     *     <li>The remaining time on the {@link Timer timer} elapsed</li>
     *     <li>The thread was interrupted</li>
     * </ol>
     *
     * @param timer Timer that provides time to wait
     */
    void awaitWakeup(Timer timer) {
        try {
            lock.lock();

            while (!wokenup.compareAndSet(true, false)) {
                // Update the timer before we head into the loop in case it took a while to get the lock.
                timer.update();

                if (timer.isExpired()) {
                    // If the thread was interrupted before we start waiting, it still counts as
                    // interrupted from the point of view of the KafkaConsumer.poll(Duration) contract.
                    // We only need to check this when we are not going to wait because waiting
                    // already checks whether the thread is interrupted.
                    if (Thread.interrupted())
                        throw new InterruptException("Interrupted waiting for results from fetching records");

                    break;
                }

                if (!blockingCondition.await(timer.remainingMs(), TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
        } catch (InterruptedException e) {
            throw new InterruptException("Interrupted waiting for results from fetching records", e);
        } finally {
            lock.unlock();
            timer.update();
        }
    }

    void wakeup() {
        try {
            lock.lock();
            wokenup.set(true);
            blockingCondition.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Updates the buffer to retain only the fetch data that corresponds to the given partitions. Any previously
     * {@link CompletedFetch fetched data} is removed if its partition is not in the given set of partitions.
     *
     * @param partitions {@link Set} of {@link TopicPartition}s for which any buffered data should be kept
     */
    void retainAll(final Set<TopicPartition> partitions) {
        try {
            lock.lock();

            completedFetches.removeIf(cf -> maybeDrain(partitions, cf));

            if (maybeDrain(partitions, nextInLineFetch))
                nextInLineFetch = null;

            prefetchInvalidated.retainAll(partitions);
            droppedPartitions.retainAll(partitions);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drains (i.e. <em>removes</em>) the contents of the given {@link CompletedFetch} as its data should not
     * be returned to the user.
     */
    private boolean maybeDrain(final Set<TopicPartition> partitions, final CompletedFetch completedFetch) {
        if (completedFetch != null && !partitions.contains(completedFetch.partition)) {
            log.debug("Removing {} from buffered fetch data as it is not in the set of partitions to retain ({})", completedFetch.partition, partitions);
            completedFetch.drain();
            return true;
        } else {
            return false;
        }
    }

    /**
     * Return the set of {@link TopicPartition partitions} for which we have data in the buffer.
     *
     * @return {@link TopicPartition Partition} set
     */
    Set<TopicPartition> bufferedPartitions() {
        try {
            lock.lock();

            final Set<TopicPartition> partitions = new HashSet<>();

            if (nextInLineFetch != null && !nextInLineFetch.isConsumed()) {
                partitions.add(nextInLineFetch.partition);
            }

            completedFetches.forEach(cf -> partitions.add(cf.partition));
            return partitions;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        try {
            lock.lock();

            idempotentCloser.close(
                    () -> retainAll(Collections.emptySet()),
                    () -> log.warn("The fetch buffer was already closed")
            );
        } finally {
            lock.unlock();
        }
    }
}
