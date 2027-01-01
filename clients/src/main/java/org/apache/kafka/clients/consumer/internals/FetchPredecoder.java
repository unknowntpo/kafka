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
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.BufferSupplier;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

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
 * {@link Deserializers#simple()}. Of others, each decoder thread has a copy of its own, so that no copy is called by two
 * threads. Only the configuration can name a class to make copies of. A deserializer that the user passed as an object
 * is called by the application thread only.
 */
final class FetchPredecoder<K, V> implements AutoCloseable {

    private final FetchConfig fetchConfig;
    // Gives the deserializers of the calling decoder thread, or null if there are none for it
    private final Supplier<Deserializers<K, V>> deserializers;
    // One copy for each decoder thread. Empty if the threads share the deserializers of the consumer.
    private final List<Deserializers<K, V>> copies;
    // The decompression buffers of all decoder threads. BufferSupplier.create() is not thread-safe.
    private final BufferSupplier bufferSupplier = new SharedBufferSupplier();
    private final ThreadPoolExecutor executor;
    private final DecodedBytesLimit decodedBytesLimit;

    FetchPredecoder(FetchConfig fetchConfig, Deserializers<K, V> deserializers, int threads,
                    DecodedBytesLimit decodedBytesLimit) {
        this(fetchConfig, () -> deserializers, List.of(), threads, decodedBytesLimit);
    }

    // Each of the threads takes one of the copies.
    private FetchPredecoder(FetchConfig fetchConfig, List<Deserializers<K, V>> copies, DecodedBytesLimit decodedBytesLimit) {
        this(fetchConfig, ThreadLocal.withInitial(new ConcurrentLinkedDeque<>(copies)::poll)::get, copies, copies.size(),
                decodedBytesLimit);
    }

    private FetchPredecoder(FetchConfig fetchConfig, Supplier<Deserializers<K, V>> deserializers,
                            List<Deserializers<K, V>> copies, int threads, DecodedBytesLimit decodedBytesLimit) {
        this.fetchConfig = fetchConfig;
        this.deserializers = deserializers;
        this.copies = copies;
        this.decodedBytesLimit = decodedBytesLimit;
        AtomicInteger id = new AtomicInteger();
        this.executor = new ThreadPoolExecutor(threads, threads, 1, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), r -> {
            Thread t = new Thread(r, "consumer-fetch-decoder-" + id.getAndIncrement());
            t.setDaemon(true);
            return t;
        }, new ThreadPoolExecutor.DiscardPolicy()) {
            // Called once, when all threads have ended, so no thread uses a copy any more.
            @Override
            protected void terminated() {
                closeAll(copies);
            }
        };
        // A thread that has a copy keeps it until the end.
        this.executor.allowCoreThreadTimeOut(copies.isEmpty());
    }

    /**
     * @param deserializers the deserializers of the application thread
     * @param keyDeserializer the object that the user passed, or null if the configuration names the class
     * @param valueDeserializer the same for the values
     * @return a decoder with {@code min(4, processors / 2)} threads, at least one, or null if the deserializers
     *         may keep state and have no copies, in which case the application thread decodes the records
     */
    static <K, V> FetchPredecoder<K, V> maybeCreate(ConsumerConfig config, FetchConfig fetchConfig,
                                                    Deserializers<K, V> deserializers,
                                                    Deserializer<K> keyDeserializer, Deserializer<V> valueDeserializer,
                                                    Metrics metrics, DecodedBytesLimit decodedBytesLimit) {
        // Measurement switch: the number of decoder threads. With 0 the application thread decodes the records.
        int threads = Integer.getInteger("c3x.decoderThreads",
                Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2)));
        if (threads <= 0)
            return null;
        if (deserializers.simple())
            return new FetchPredecoder<>(fetchConfig, deserializers, threads, decodedBytesLimit);
        // Experimental switch: each decoder thread has its own copy of the deserializers.
        if (!Boolean.getBoolean("c3x.deserializerPerThread") || !hasCopies(keyDeserializer) || !hasCopies(valueDeserializer))
            return null;
        List<Deserializers<K, V>> copies = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++)
                copies.add(new Deserializers<>(config, keyDeserializer, valueDeserializer, metrics, String.valueOf(i)));
        } catch (RuntimeException | Error e) {
            closeAll(copies);
            throw e;
        }
        return new FetchPredecoder<>(fetchConfig, copies, decodedBytesLimit);
    }

    // A new one is created from the configuration, and one that keeps no state can stand for its copies.
    private static boolean hasCopies(Deserializer<?> passedByUser) {
        return passedByUser == null || Deserializers.isSimple(passedByUser);
    }

    private static void closeAll(List<? extends Deserializers<?, ?>> copies) {
        copies.forEach(copy -> Utils.closeQuietly(copy, "deserializers of a decoder thread"));
    }

    /** The deserializers that the decoder threads do not share with the application thread. */
    List<Deserializer<?>> copiedDeserializers() {
        List<Deserializer<?>> all = new ArrayList<>();
        for (Deserializers<K, V> copy : copies) {
            all.add(copy.keyDeserializer());
            all.add(copy.valueDeserializer());
        }
        return all;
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
        Deserializers<K, V> own = deserializers.get();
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

    @Override
    public void close() {
        stop();
        try {
            executor.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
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
