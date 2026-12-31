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
    // What the network thread asks to drop, see askToDropPausedData. Written with the lock.
    private volatile Map<Integer, Long> bytesToDropByNode = Map.of();
    // See wasDropped
    private final Set<TopicPartition> droppedPartitions = ConcurrentHashMap.newKeySet();

    // Partitions whose buffered data was found stale by the application thread. No prefetch is sent for them
    // until a fetch has been sent from the consumed position again.
    private final Set<TopicPartition> prefetchInvalidated = ConcurrentHashMap.newKeySet();

    /** A summary of the buffered data of one partition. It decides whether and where a prefetch is sent. */
    static final class BufferedState {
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
        BufferedState state = states.computeIfAbsent(cf.partition, tp -> new BufferedState());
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
     * Asks the application thread to drop data of paused partitions the next time it collects records. The network
     * thread calls this when a partition that the application wants to read has no data, and there is no room to fetch
     * more. Only the application thread can drop the data, because it may have open streams of these fetches.
     *
     * @param bytesByNode how many bytes to free, by the broker that sent them
     * @return true if there is data that can be dropped, so that it is worth to wake up the application thread
     */
    boolean askToDropPausedData(Map<Integer, Long> bytesByNode, Predicate<TopicPartition> isPaused, Predicate<TopicPartition> isFetchable) {
        try {
            lock.lock();
            bytesToDropByNode = bytesByNode;
            return !bytesByNode.isEmpty() && !pausedDataToDrop(bytesByNode, isPaused, isFetchable).isEmpty();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Drops data of paused partitions if the network thread asked for it. The partitions fetch it again from their
     * position after they are resumed. This is the only place that drops data to make room. Called on the application
     * thread.
     */
    void dropPausedDataIfAsked(Predicate<TopicPartition> isPaused, Predicate<TopicPartition> isFetchable) {
        if (bytesToDropByNode.isEmpty())
            return;
        Set<CompletedFetch> toDrop;
        try {
            lock.lock();
            toDrop = pausedDataToDrop(bytesToDropByNode, isPaused, isFetchable);
            bytesToDropByNode = Map.of();
            completedFetches.removeIf(toDrop::contains);
            if (nextInLineFetch != null && toDrop.contains(nextInLineFetch))
                nextInLineFetch = null;
        } finally {
            lock.unlock();
        }
        for (CompletedFetch fetch : toDrop) {
            log.debug("Dropping {} bytes of paused partition {} to make room", fetch.sizeInBytes, fetch.partition);
            droppedPartitions.add(fetch.partition);
            stats().pausedDropCount.incrementAndGet();
            stats().pausedDropBytes.addAndGet(fetch.sizeInBytes);
            fetch.drain();
        }
    }

    /**
     * Chooses the data to drop. A response is freed only as a whole, so only responses are chosen of which nothing but
     * data of paused partitions is left. The oldest one is dropped first.
     *
     * <p>Data that was already dropped once, and of which nothing was returned since, is dropped last, and then the
     * newest first. So when the application resumes many partitions in turn, the data that has waited longest is still
     * there when its turn comes. Otherwise each partition could lose its data again before the application reads it.
     *
     * <p>Nothing is dropped for a broker that has data the application can read. Reading it makes room too.
     */
    private Set<CompletedFetch> pausedDataToDrop(Map<Integer, Long> bytesByNode, Predicate<TopicPartition> isPaused,
                                                 Predicate<TopicPartition> isFetchable) {
        Map<FetchedResponse, List<CompletedFetch>> byResponse = new HashMap<>();
        Set<Integer> nodesToWaitFor = new HashSet<>();
        for (CompletedFetch fetch : unconsumedFetches()) {
            byResponse.computeIfAbsent(fetch.response(), r -> new ArrayList<>()).add(fetch);
            if (isFetchable.test(fetch.partition))
                nodesToWaitFor.add(fetch.response().node);
        }

        List<FetchedResponse> candidates = new ArrayList<>();
        Set<FetchedResponse> droppedBefore = new HashSet<>();
        byResponse.forEach((response, fetches) -> {
            if (bytesByNode.containsKey(response.node) && !nodesToWaitFor.contains(response.node)
                    && fetches.size() == response.partsLeft() && fetches.stream().allMatch(fetch -> isPaused.test(fetch.partition))) {
                candidates.add(response);
                if (fetches.stream().anyMatch(fetch -> droppedPartitions.contains(fetch.partition)))
                    droppedBefore.add(response);
            }
        });
        candidates.sort(Comparator.comparing((FetchedResponse response) -> droppedBefore.contains(response))
                .thenComparingLong(response -> droppedBefore.contains(response) ? -response.sequence : response.sequence));

        Set<CompletedFetch> toDrop = new LinkedHashSet<>();
        Map<Integer, Long> missing = new HashMap<>(bytesByNode);
        for (FetchedResponse response : candidates) {
            if (missing.get(response.node) <= 0)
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

    /** Whether data of the partition was dropped to make room, and no record of it was returned since. */
    boolean wasDropped(TopicPartition partition) {
        return droppedPartitions.contains(partition);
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
