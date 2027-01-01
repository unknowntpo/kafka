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

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.ClusterResourceListener;
import org.apache.kafka.common.metrics.Monitorable;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.BufferSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Decodes fetch responses before the application asks for them. A {@link CompletedFetch} is handed to a decoder
 * thread as soon as it is buffered. That thread verifies, decompresses and deserializes its records, and the
 * application thread then only takes the decoded records. If the application thread reaches a
 * {@link CompletedFetch} that no decoder has started, it decodes it itself, so it never waits for the queue.
 * A fetch that does not fit into the queue is left to the application thread as well.
 *
 * <p>The decoded records that wait for the application thread are bounded, see {@link DecodedBytesLimit}. A decoder
 * that reaches the bound in the middle of a fetch leaves the rest of it to the application thread.
 *
 * <p>All decoder threads share the deserializers of the consumer if these keep no state between calls, see
 * {@link Deserializers#simple()}. Of others, each decoder thread can have a copy of its own, which the configuration
 * names. A copy is created and configured by the thread that creates the consumer. One decoder thread calls
 * {@code deserialize()} of it, and closes it when the thread ends.
 */
final class FetchPredecoder<K, V> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FetchPredecoder.class);

    private final FetchConfig fetchConfig;
    // Shared by the decoder threads. Null if each of them has a copy.
    private final Deserializers<K, V> deserializers;
    // The copies that no decoder thread has taken
    private final Queue<Deserializers<K, V>> freeCopies;
    private final ThreadLocal<Deserializers<K, V>> ownCopy = new ThreadLocal<>();
    // Counts the copies that are not closed
    private final CountDownLatch openCopies;
    // The decompression buffers of all decoder threads. BufferSupplier.create() is not thread-safe.
    private final BufferSupplier bufferSupplier = new SharedBufferSupplier();
    private final ThreadPoolExecutor executor;
    private final DecodedBytesLimit decodedBytesLimit;

    FetchPredecoder(FetchConfig fetchConfig, Deserializers<K, V> deserializers, int threads,
                    DecodedBytesLimit decodedBytesLimit) {
        this(fetchConfig, deserializers, new ConcurrentLinkedQueue<>(), threads, decodedBytesLimit);
    }

    private FetchPredecoder(FetchConfig fetchConfig, Deserializers<K, V> deserializers, Queue<Deserializers<K, V>> copies,
                            int threads, DecodedBytesLimit decodedBytesLimit) {
        this.fetchConfig = fetchConfig;
        this.deserializers = deserializers;
        this.freeCopies = copies;
        this.openCopies = new CountDownLatch(copies.size());
        this.decodedBytesLimit = decodedBytesLimit;
        AtomicInteger id = new AtomicInteger();
        this.executor = new ThreadPoolExecutor(threads, threads, 1, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), r -> {
            Thread t = new Thread(deserializers != null ? r : () -> runWithCopy(r), "consumer-fetch-decoder-" + id.getAndIncrement());
            t.setDaemon(true);
            return t;
        }, new ThreadPoolExecutor.DiscardPolicy());
        // A thread that has a copy keeps it until the end.
        this.executor.allowCoreThreadTimeOut(deserializers != null);
    }

    /**
     * @param deserializers the deserializers of the application thread
     * @param namedByConfig true if the configuration names both, false if the user passed one of them as an object
     * @return a decoder with {@code min(4, processors / 2)} threads, at least one, or null if the deserializers
     *         may keep state and have no copies, in which case the application thread decodes the records
     */
    static <K, V> FetchPredecoder<K, V> maybeCreate(ConsumerConfig config, FetchConfig fetchConfig,
                                                    Deserializers<K, V> deserializers, boolean namedByConfig,
                                                    DecodedBytesLimit decodedBytesLimit) {
        boolean simple = deserializers.simple();
        // Experimental switch: each decoder thread has its own copy of the deserializers.
        if (!simple && !(namedByConfig && Boolean.getBoolean("c3x.deserializerPerThread") && canHaveCopies(deserializers)))
            return null;
        // Measurement switch: the number of decoder threads. With 0 the application thread decodes the records.
        int threads = Integer.getInteger("c3x.decoderThreads",
                Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2)));
        if (threads <= 0)
            return null;
        if (simple)
            return new FetchPredecoder<>(fetchConfig, deserializers, threads, decodedBytesLimit);
        Queue<Deserializers<K, V>> copies = new ConcurrentLinkedQueue<>();
        FetchPredecoder<K, V> predecoder = null;
        try {
            for (int i = 0; i < threads; i++)
                copies.add(new Deserializers<>(config, null, null, null));
            predecoder = new FetchPredecoder<>(fetchConfig, null, copies, threads, decodedBytesLimit);
            // Each thread takes a copy and closes it later, so the application thread never waits for close() of a copy.
            predecoder.executor.prestartAllCoreThreads();
            return predecoder;
        } catch (Throwable t) {
            if (predecoder != null)
                predecoder.stop();
            for (Deserializers<K, V> copy = copies.poll(); copy != null; copy = copies.poll())
                Utils.closeQuietly(copy, "deserializers of a decoder thread");
            throw t;
        }
    }

    private static boolean canHaveCopies(Deserializers<?, ?> deserializers) {
        return Stream.of(deserializers.keyDeserializer(), deserializers.valueDeserializer()).noneMatch(deserializer ->
                // called by the network thread
                deserializer instanceof ClusterResourceListener
                // sensors with the same name are one sensor, so the copies would count into each other's metrics
                || deserializer instanceof Monitorable);
    }

    private void runWithCopy(Runnable worker) {
        Deserializers<K, V> copy = freeCopies.poll();
        ownCopy.set(copy);
        try {
            worker.run();
        } finally {
            if (copy != null) {
                closeCopy(copy);
                openCopies.countDown();
            }
        }
    }

    // The interrupt that stops the thread is not meant for close(), and neither is one that the other close() left.
    private static void closeCopy(Deserializers<?, ?> copy) {
        for (Deserializer<?> deserializer : List.of(copy.keyDeserializer(), copy.valueDeserializer())) {
            Thread.interrupted();
            Utils.closeQuietly(deserializer, "deserializer of a decoder thread");
        }
    }

    /**
     * Queues the fetch for decoding. Called on the network thread. After {@link #close()} the fetch is not queued, and
     * the application thread decodes it itself. The fetch leaves the queue when another thread takes or drops it, so
     * the queue holds only fetches that are in the {@link FetchBuffer}, and the limit of that data bounds it too.
     */
    void submit(CompletedFetch completedFetch) {
        Runnable decode = () -> decode(completedFetch);
        completedFetch.setQueuedDecodeCancellation(() -> executor.remove(decode));
        executor.execute(decode);
        // Another thread may have taken the fetch before it was in the queue.
        if (!completedFetch.isWaitingForDecoder())
            executor.remove(decode);
    }

    // Called on a decoder thread. While it waits for room, the application thread can still take the fetch.
    private void decode(CompletedFetch completedFetch) {
        try {
            decodedBytesLimit.awaitRoom();
        } catch (InterruptedException e) {
            // stopped: the application thread decodes this fetch
            Thread.currentThread().interrupt();
            return;
        }
        Deserializers<K, V> own = deserializers != null ? deserializers : ownCopy.get();
        // null in a thread that replaces one that died: the application thread decodes this fetch
        if (own != null)
            completedFetch.predecode(fetchConfig, own, bufferSupplier, decodedBytesLimit);
    }

    /**
     * Asks the decoder threads to stop, without waiting for them. A running decode stops at the next record, and no
     * other decode starts. The application thread can decode the records that are left.
     */
    void stop() {
        executor.shutdownNow();
    }

    // Visible for testing
    int queuedDecodes() {
        return executor.getQueue().size();
    }

    /**
     * Stops the decoder threads and waits at most one second until they have ended and closed their copies. A thread
     * that needs longer closes its copy later. An interrupt ends the wait.
     */
    @Override
    public void close() {
        stop();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        boolean closed = false;
        try {
            executor.awaitTermination(1, TimeUnit.SECONDS);
            closed = openCopies.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!closed && openCopies.getCount() > 0)
            log.warn("{} decoder threads still use their deserializers, and close them when they end", openCopies.getCount());
        bufferSupplier.close();
    }

    /** A decompression buffer cache that several threads can use at once. */
    private static final class SharedBufferSupplier extends BufferSupplier {
        private final ConcurrentHashMap<Integer, ConcurrentLinkedDeque<ByteBuffer>> cache = new ConcurrentHashMap<>();

        @Override
        public ByteBuffer get(int capacity) {
            ConcurrentLinkedDeque<ByteBuffer> buffers = cache.get(capacity);
            ByteBuffer buffer = buffers == null ? null : buffers.pollFirst();
            return buffer != null ? buffer : ByteBuffer.allocate(capacity);
        }

        @Override
        public void release(ByteBuffer buffer) {
            buffer.clear();
            cache.computeIfAbsent(buffer.capacity(), k -> new ConcurrentLinkedDeque<>()).addFirst(buffer);
        }

        @Override
        public void close() {
            cache.clear();
        }
    }
}
