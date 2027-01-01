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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Monitorable;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteBufferDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

/** Tests of decoder threads that each have a copy of the deserializers that the configuration names. */
public class DeserializerCopiesTest {
    private static final TopicPartition TP = new TopicPartition("topic", 0);
    private static final int SIZE = 512 * 1024;
    private static final int RECORDS = 5;
    private static final int THREADS = 2;
    private static final long WAIT_MS = 30_000;
    private static final FetchConfig FETCH_CONFIG = new FetchConfig(config(ByteArrayDeserializer.class));

    private final Metrics metrics = new Metrics();
    private final ReceiveBufferPool pool = new ReceiveBufferPool(64 * 1024 * 1024);

    @BeforeEach
    public void setUp() {
        System.setProperty("c3x.deserializerPerThread", "true");
        System.setProperty("c3x.decoderThreads", String.valueOf(THREADS));
        CallerRecordingDeserializer.reset();
        LifecycleCountingDeserializer.reset();
        BlockingDeserializer.reset();
    }

    @AfterEach
    public void tearDown() {
        System.clearProperty("c3x.deserializerPerThread");
        System.clearProperty("c3x.decoderThreads");
        metrics.close();
    }

    @Test
    public void testEachDecoderThreadCallsACopyOfItsOwn() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(CallerRecordingDeserializer.class)) {
            CompletedFetch first = newFetch(CompressionType.LZ4);
            CompletedFetch second = newFetch(CompressionType.LZ4);
            consumer.predecoder.submit(first);
            consumer.predecoder.submit(second);
            consumer.awaitRecords(first);
            consumer.awaitRecords(second);

            assertEquals(THREADS, CallerRecordingDeserializer.CALLERS.size());
            CallerRecordingDeserializer.CALLERS.values().forEach(threads -> assertEquals(1, threads.size()));
        }
    }

    @Test
    public void testEachCopyIsConfigured() {
        try (ConsumerParts<byte[]> ignored = new ConsumerParts<>(LifecycleCountingDeserializer.class)) {
            assertEquals(1 + THREADS, LifecycleCountingDeserializer.CONFIGURED.get());
        }
    }

    @Test
    public void testCloseClosesEachCopyOnce() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleCountingDeserializer.class)) {
            consumer.predecoder.stop();
            consumer.predecoder.close();
            assertEquals(THREADS, LifecycleCountingDeserializer.CLOSED.get());
        }
    }

    @Test
    public void testACopyInUseIsClosedAfterItsCallHasEnded() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(BlockingDeserializer.class)) {
            consumer.predecoder.submit(newFetch(CompressionType.LZ4));
            BlockingDeserializer.called.await(WAIT_MS, TimeUnit.MILLISECONDS);
            consumer.predecoder.close();
            assertEquals(0, BlockingDeserializer.CLOSED.get());

            BlockingDeserializer.proceed.countDown();
            TestUtils.waitForCondition(() -> BlockingDeserializer.CLOSED.get() == THREADS, WAIT_MS, "the copies should be closed");
        }
    }

    @Test
    public void testAFailedConfigureClosesTheCopiesBeforeIt() {
        // the one of the application thread and one copy can be configured
        LifecycleCountingDeserializer.configurable = 2;
        assertThrows(KafkaException.class, () -> new ConsumerParts<>(LifecycleCountingDeserializer.class));
        assertEquals(1, LifecycleCountingDeserializer.CLOSED.get());
    }

    @Test
    public void testADeserializerThatTheUserPassedHasNoCopies() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(new LifecycleCountingDeserializer())) {
            assertNull(consumer.predecoder);
        }
    }

    @Test
    public void testWithoutTheSwitchThereAreNoCopies() {
        System.clearProperty("c3x.deserializerPerThread");
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleCountingDeserializer.class)) {
            assertNull(consumer.predecoder);
        }
    }

    @Test
    public void testTheMetricsOfACopyHaveTheDecoderAsATag() {
        try (ConsumerParts<byte[]> ignored = new ConsumerParts<>(MetricAddingDeserializer.class)) {
            assertEquals(Arrays.asList("0", "1", null), metrics.metrics().keySet().stream()
                    .filter(name -> name.name().equals(MetricAddingDeserializer.METRIC))
                    .map(name -> name.tags().get("decoder"))
                    .sorted(Comparator.nullsLast(Comparator.naturalOrder()))
                    .collect(Collectors.toList()));
        }
    }

    /** The values are buffers that the application keeps. */
    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testNothingWritesIntoAValueThatKeepsItsBuffer(CompressionType compression) throws Exception {
        try (ConsumerParts<ByteBuffer> consumer = new ConsumerParts<>(ByteBufferDeserializer.class)) {
            List<ConsumerRecord<byte[], ByteBuffer>> records = consumer.decodeAndOverwriteTheResponse(compression);
            for (int i = 0; i < RECORDS; i++)
                assertEquals(ByteBuffer.wrap(value(i)), records.get(i).value());
        }
    }

    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testNothingWritesIntoAHeaderThatTheApplicationKeeps(CompressionType compression) throws Exception {
        try (ConsumerParts<ByteBuffer> consumer = new ConsumerParts<>(ByteBufferDeserializer.class)) {
            List<ConsumerRecord<byte[], ByteBuffer>> records = consumer.decodeAndOverwriteTheResponse(compression);
            for (int i = 0; i < RECORDS; i++)
                assertArrayEquals(value(i), records.get(i).headers().lastHeader("header").value());
        }
    }

    @Test
    public void testAFailedRecordIsRaisedAfterTheRecordsBeforeIt() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(FailingAtRecordThreeDeserializer.class)) {
            CompletedFetch fetch = newFetch(CompressionType.LZ4);
            consumer.predecoder.submit(fetch);
            assertEquals(3, consumer.awaitRecords(fetch).size());
            RecordDeserializationException e = assertThrows(RecordDeserializationException.class,
                    () -> fetch.fetchRecords(FETCH_CONFIG, consumer.deserializers, RECORDS));
            assertEquals(3, e.offset());
        }
    }

    private static ConsumerConfig config(Class<?> valueDeserializer) {
        return new ConsumerConfig(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9999",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer.getName()));
    }

    private static byte[] value(int i) {
        return ("value-" + i).getBytes();
    }

    private CompletedFetch newFetch(CompressionType compression) {
        return newFetch(ByteBuffer.allocate(SIZE), compression);
    }

    /** One batch of {@link #RECORDS} records, each with a header that has the same bytes as the value. */
    private CompletedFetch newFetch(ByteBuffer buffer, CompressionType compression) {
        ByteBuffer writable = buffer.duplicate();
        try (MemoryRecordsBuilder builder = MemoryRecords.builder(writable, Compression.of(compression).build(),
                TimestampType.CREATE_TIME, 0)) {
            for (int i = 0; i < RECORDS; i++)
                builder.append(i, null, value(i), new Header[] {new RecordHeader("header", value(i))});
            builder.build();
        }
        writable.flip();
        buffer.limit(writable.limit());
        LogContext logContext = new LogContext();
        ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.NONE);
        subscriptions.assignFromUser(Set.of(TP));
        return new CompletedFetch(logContext.logger(CompletedFetch.class), subscriptions, BufferSupplier.create(), TP,
                new FetchResponseData.PartitionData().setPartitionIndex(TP.partition())
                        .setRecords(MemoryRecords.readableRecords(buffer.duplicate())),
                mock(FetchMetricsAggregator.class), 0L);
    }

    /** The parts of a consumer that know the deserializers. */
    private final class ConsumerParts<V> implements AutoCloseable {
        final Deserializers<byte[], V> deserializers;
        final FetchPredecoder<byte[], V> predecoder;

        ConsumerParts(Class<? extends Deserializer<V>> named) {
            this(config(named), null);
        }

        ConsumerParts(Deserializer<V> passed) {
            this(config(ByteArrayDeserializer.class), passed);
        }

        private ConsumerParts(ConsumerConfig config, Deserializer<V> passed) {
            deserializers = new Deserializers<>(config, null, passed, metrics);
            predecoder = FetchPredecoder.maybeCreate(config, FETCH_CONFIG, deserializers, null, passed, metrics,
                    new DecodedBytesLimit(1024 * 1024));
        }

        /** Waits until a decoder thread has taken the fetch and is done with it. */
        List<ConsumerRecord<byte[], V>> awaitRecords(CompletedFetch fetch) throws InterruptedException {
            TestUtils.waitForCondition(() -> !fetch.isWaitingForDecoder(), WAIT_MS, "a decoder thread should take the fetch");
            CountDownLatch done = new CountDownLatch(1);
            if (!fetch.takeOwnershipOrNotify(done::countDown))
                done.await(WAIT_MS, TimeUnit.MILLISECONDS);
            return fetch.fetchRecords(FETCH_CONFIG, deserializers, RECORDS);
        }

        List<ConsumerRecord<byte[], V>> decodeAndOverwriteTheResponse(CompressionType compression) throws InterruptedException {
            ByteBuffer response = pool.tryAllocate(SIZE);
            CompletedFetch fetch = newFetch(response, compression);
            ReceiveBufferPool.Lease lease = new ReceiveBufferPool.Lease(pool);
            fetch.receiveLease(lease, response);
            predecoder.submit(fetch);
            List<ConsumerRecord<byte[], V>> records = awaitRecords(fetch);
            fetch.drain();
            Arrays.fill(pool.tryAllocate(SIZE).array(), (byte) 0x7F);
            return records;
        }

        @Override
        public void close() {
            if (predecoder != null)
                predecoder.close();
            deserializers.close();
        }
    }

    /** Records which threads call each instance. The first call of an instance waits until another one is called too. */
    public static final class CallerRecordingDeserializer implements Deserializer<byte[]> {
        static final Map<CallerRecordingDeserializer, Set<Thread>> CALLERS = new ConcurrentHashMap<>();
        static volatile CountDownLatch allCalled;

        static void reset() {
            CALLERS.clear();
            allCalled = new CountDownLatch(THREADS);
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            Set<Thread> threads = CALLERS.computeIfAbsent(this, instance -> {
                allCalled.countDown();
                return ConcurrentHashMap.newKeySet();
            });
            threads.add(Thread.currentThread());
            await(allCalled);
            return data;
        }
    }

    /** Counts the calls of configure() and close() of all instances. Only the first ones can be configured. */
    public static final class LifecycleCountingDeserializer implements Deserializer<byte[]> {
        static final AtomicInteger CONFIGURED = new AtomicInteger();
        static final AtomicInteger CLOSED = new AtomicInteger();
        static volatile int configurable;

        static void reset() {
            CONFIGURED.set(0);
            CLOSED.set(0);
            configurable = Integer.MAX_VALUE;
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            if (CONFIGURED.incrementAndGet() > configurable)
                throw new KafkaException("cannot be configured");
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            return data;
        }

        @Override
        public void close() {
            CLOSED.incrementAndGet();
        }
    }

    /** Stays in its first call until the test lets it go on, whatever interrupts it. */
    public static final class BlockingDeserializer implements Deserializer<byte[]> {
        static final AtomicInteger CLOSED = new AtomicInteger();
        static volatile CountDownLatch called;
        static volatile CountDownLatch proceed;

        static void reset() {
            CLOSED.set(0);
            called = new CountDownLatch(1);
            proceed = new CountDownLatch(1);
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            called.countDown();
            while (proceed.getCount() > 0)
                await(proceed);
            return data;
        }

        @Override
        public void close() {
            CLOSED.incrementAndGet();
        }
    }

    /** Adds a metric with the same name in each instance. */
    public static final class MetricAddingDeserializer implements Deserializer<byte[]>, Monitorable {
        static final String METRIC = "metric-of-the-deserializer";

        @Override
        public void withPluginMetrics(PluginMetrics pluginMetrics) {
            MetricName name = pluginMetrics.metricName(METRIC, "", new LinkedHashMap<>());
            pluginMetrics.addMetric(name, (config, now) -> 1);
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            return data;
        }
    }

    public static final class FailingAtRecordThreeDeserializer implements Deserializer<byte[]> {
        @Override
        public byte[] deserialize(String topic, byte[] data) {
            if (Arrays.equals(data, value(3)))
                throw new IllegalArgumentException("record 3");
            return data;
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(WAIT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            // the caller decides whether it waits again
        }
    }
}
