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
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.ClusterResource;
import org.apache.kafka.common.ClusterResourceListener;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.metrics.Monitorable;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteBufferDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.LogCaptureAppender;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/** Tests of decoder threads that each have a copy of the deserializers that the configuration names. */
public class DeserializerCopiesTest {
    private static final TopicPartition TP = new TopicPartition("topic", 0);
    private static final int SIZE = 512 * 1024;
    private static final int RECORDS_PER_BATCH = 5;
    private static final int RECORDS = 2 * RECORDS_PER_BATCH;
    private static final int THREADS = 2;
    private static final long WAIT_MS = 30_000;
    // The time close() may take. It is shorter than the time that a blocked copy waits for the test.
    private static final long WAIT_FOR_CLOSE_MS = 10_000;
    private static final String PER_THREAD = "c3x.deserializerPerThread";
    private static final String DECODER_THREADS = "c3x.decoderThreads";
    private static final FetchConfig FETCH_CONFIG = new FetchConfig(config(ByteArrayDeserializer.class));

    private final ReceiveBufferPool pool = new ReceiveBufferPool(64 * 1024 * 1024);
    private String perThreadBefore;
    private String decoderThreadsBefore;

    @BeforeEach
    public void setUp() {
        perThreadBefore = System.setProperty(PER_THREAD, "true");
        decoderThreadsBefore = System.setProperty(DECODER_THREADS, String.valueOf(THREADS));
        CallerRecordingDeserializer.reset();
        LifecycleRecordingDeserializer.INSTANCES.clear();
        ThirdCannotBeConfiguredDeserializer.INSTANCES.clear();
        InterruptKeepingDeserializer.reset();
        BlockingDeserializer.reset();
        BlockingCloseDeserializer.reset();
        InterruptLeavingDeserializer.INTERRUPTS.set(0);
        CloseInterruptRecordingDeserializer.reset();
        HeaderKeepingDeserializer.HEADERS.clear();
    }

    @AfterEach
    public void tearDown() {
        restore(PER_THREAD, perThreadBefore);
        restore(DECODER_THREADS, decoderThreadsBefore);
        pool.close();
    }

    private static void restore(String property, String before) {
        if (before == null)
            System.clearProperty(property);
        else
            System.setProperty(property, before);
    }

    // Which deserializers have copies

    @Test
    public void testEachDecoderThreadCallsACopyOfItsOwn() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(CallerRecordingDeserializer.class)) {
            CompletedFetch first = newFetch(CompressionType.LZ4);
            CompletedFetch second = newFetch(CompressionType.LZ4);
            consumer.predecoder.submit(first);
            consumer.predecoder.submit(second);
            consumer.takeAll(first);
            consumer.takeAll(second);

            List<Set<Thread>> callers = CallerRecordingDeserializer.INSTANCES.stream().map(instance -> instance.callers)
                    .filter(threads -> !threads.isEmpty()).collect(Collectors.toList());
            assertEquals(List.of(1, 1), callers.stream().map(Set::size).collect(Collectors.toList()));
            assertTrue(Collections.disjoint(callers.get(0), callers.get(1)));
        }
    }

    @Test
    public void testEachCopyIsConfiguredOnce() {
        try (ConsumerParts<byte[]> ignored = new ConsumerParts<>(LifecycleRecordingDeserializer.class)) {
            assertEquals(List.of(1, 1, 1), LifecycleRecordingDeserializer.INSTANCES.stream()
                    .map(instance -> instance.configured).collect(Collectors.toList()));
        }
    }

    @Test
    public void testWithoutTheSwitchThereAreNoCopies() {
        System.clearProperty(PER_THREAD);
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleRecordingDeserializer.class)) {
            assertNull(consumer.predecoder);
        }
    }

    @Test
    public void testAValueDeserializerThatTheUserPassedHasNoCopies() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(config(ByteArrayDeserializer.class), null,
                new LifecycleRecordingDeserializer())) {
            assertNull(consumer.predecoder);
        }
    }

    @Test
    public void testThereAreNoCopiesIfTheUserPassedTheKeyDeserializer() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(config(LifecycleRecordingDeserializer.class),
                new ByteArrayDeserializer(), null)) {
            assertNull(consumer.predecoder);
        }
    }

    @Test
    public void testADeserializerThatListensToClusterUpdatesHasNoCopies() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(ClusterListeningDeserializer.class)) {
            assertNull(consumer.predecoder);
        }
    }

    @Test
    public void testADeserializerThatAddsMetricsHasNoCopies() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(MetricAddingDeserializer.class)) {
            assertNull(consumer.predecoder);
        }
    }

    // When and where a copy is closed

    @Test
    public void testTheApplicationThreadClosesNoCopy() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleRecordingDeserializer.class)) {
            consumer.predecoder.close();
            assertEquals(THREADS, LifecycleRecordingDeserializer.closers().size());
            assertFalse(LifecycleRecordingDeserializer.closers().contains(Thread.currentThread()));
        }
    }

    @Test
    public void testCloseClosesEachUnusedCopyOnce() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleRecordingDeserializer.class)) {
            consumer.predecoder.close();
            consumer.predecoder.close();
            assertEquals(List.of(0, 1, 1), LifecycleRecordingDeserializer.closeCounts());
        }
    }

    @Test
    public void testAUsedCopyIsClosedOnceByTheThreadThatUsedIt() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleRecordingDeserializer.class)) {
            CompletedFetch fetch = newFetch(CompressionType.LZ4);
            consumer.predecoder.submit(fetch);
            consumer.takeAll(fetch);
            consumer.predecoder.close();

            LifecycleRecordingDeserializer used = LifecycleRecordingDeserializer.INSTANCES.stream()
                    .filter(instance -> instance.caller != null).findFirst().orElseThrow();
            assertNotSame(Thread.currentThread(), used.caller);
            assertEquals(List.of(used.caller), used.closers);
        }
    }

    @Test
    public void testACopyInUseIsClosedAfterItsCallHasEnded() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(BlockingDeserializer.class)) {
            consumer.predecoder.submit(newFetch(CompressionType.LZ4));
            await(BlockingDeserializer.called);
            consumer.predecoder.close();
            assertEquals(1, BlockingDeserializer.closed.getCount());

            BlockingDeserializer.proceed.countDown();
            await(BlockingDeserializer.closed);
        }
    }

    @Test
    public void testTheInterruptThatStopsADecoderThreadDoesNotReachCloseOfItsCopy() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(InterruptKeepingDeserializer.class)) {
            consumer.predecoder.submit(newFetch(CompressionType.LZ4));
            await(InterruptKeepingDeserializer.called);
            consumer.predecoder.close();
            await(InterruptKeepingDeserializer.closed);
            assertTrue(InterruptKeepingDeserializer.interruptedInCall);
            assertFalse(InterruptKeepingDeserializer.interruptedInClose);
        }
    }

    @Test
    public void testAnInterruptThatTheKeyDeserializerLeavesDoesNotReachCloseOfTheValueDeserializer() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(
                config(InterruptLeavingDeserializer.class, CloseInterruptRecordingDeserializer.class), null, null)) {
            consumer.predecoder.stop();
            await(CloseInterruptRecordingDeserializer.closed);
            assertEquals(THREADS, InterruptLeavingDeserializer.INTERRUPTS.get());
            assertFalse(CloseInterruptRecordingDeserializer.interrupted);
        }
    }

    @Test
    public void testASecondStopDoesNotInterruptCloseOfACopy() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(CloseInterruptRecordingDeserializer.class)) {
            CloseInterruptRecordingDeserializer.proceed = new CountDownLatch(1);
            consumer.predecoder.stop();
            await(CloseInterruptRecordingDeserializer.closing);
            consumer.predecoder.stop();
            CloseInterruptRecordingDeserializer.proceed.countDown();
            await(CloseInterruptRecordingDeserializer.closed);
            assertFalse(CloseInterruptRecordingDeserializer.interrupted);
        }
    }

    @Test
    public void testCloseKeepsTheInterruptOfTheCaller() {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(LifecycleRecordingDeserializer.class)) {
            assertTrue(closeInterrupted(consumer.predecoder));
        }
    }

    /** @return whether the calling thread is still interrupted after close() */
    private static boolean closeInterrupted(FetchPredecoder<?, ?> predecoder) {
        Thread.currentThread().interrupt();
        try {
            predecoder.close();
        } finally {
            // also clears it for the next test
            if (!Thread.interrupted())
                return false;
        }
        return true;
    }

    @Test
    public void testCopiesThatBlockInCloseDoNotBlockTheConsumer() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(BlockingCloseDeserializer.class)) {
            try {
                Thread closer = new Thread(consumer.predecoder::close);
                closer.setDaemon(true);
                closer.start();
                await(BlockingCloseDeserializer.closing);
                closer.join(WAIT_FOR_CLOSE_MS);
                assertFalse(closer.isAlive());
                assertEquals(THREADS, BlockingCloseDeserializer.closed.getCount());
            } finally {
                BlockingCloseDeserializer.proceed.countDown();
            }
            await(BlockingCloseDeserializer.closed);
        }
    }

    @Test
    public void testAnInterruptedCloseReportsTheCopiesThatAreStillOpen() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(BlockingCloseDeserializer.class);
             LogCaptureAppender log = LogCaptureAppender.createAndRegister(FetchPredecoder.class)) {
            log.setClassLogger(FetchPredecoder.class, Level.WARN);
            try {
                closeInterrupted(consumer.predecoder);
                assertEquals(List.of(THREADS + " decoder threads still use their deserializers, and close them when they end"),
                        log.getMessages());
            } finally {
                BlockingCloseDeserializer.proceed.countDown();
            }
        }
    }

    // A consumer that fails to start

    @Test
    public void testAConsumerThatCannotConfigureACopyClosesAllDeserializersOnce() {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9999",
                ConsumerConfig.GROUP_PROTOCOL_CONFIG, "consumer",
                ConsumerConfig.GROUP_ID_CONFIG, "group",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ThirdCannotBeConfiguredDeserializer.class.getName());
        assertThrows(KafkaException.class, () -> new KafkaConsumer<byte[], byte[]>(config));
        assertEquals(List.of(1, 1, 1), ThirdCannotBeConfiguredDeserializer.INSTANCES.stream()
                .map(instance -> instance.closed).collect(Collectors.toList()));
    }

    // Nothing writes into the data that a deserializer or the application keeps

    /** Without this, the tests below would not overwrite the response of a decoder that gives it back too early. */
    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testTheResponseIsUsedAgainAfterDeserializersThatCopy(CompressionType compression) throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(ByteArrayDeserializer.class)) {
            ByteBuffer response = pool.tryAllocate(SIZE);
            consumer.decodeAndDrain(response, compression, false);
            assertSame(response.array(), pool.tryAllocate(SIZE).array());
        }
    }

    @Test
    public void testAnUncompressedResponseIsNotUsedAgainAfterADeserializerThatKeepsItsBuffer() throws Exception {
        try (ConsumerParts<ByteBuffer> consumer = new ConsumerParts<>(ByteBufferDeserializer.class)) {
            ByteBuffer response = pool.tryAllocate(SIZE);
            consumer.decodeAndDrain(response, CompressionType.NONE, false);
            assertNotSame(response.array(), pool.tryAllocate(SIZE).array());
        }
    }

    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testNothingWritesIntoAValueThatKeepsItsBuffer(CompressionType compression) throws Exception {
        try (ConsumerParts<ByteBuffer> consumer = new ConsumerParts<>(ByteBufferDeserializer.class)) {
            List<ConsumerRecord<byte[], ByteBuffer>> records = consumer.decodeAndOverwriteTheResponse(compression);
            assertEquals(IntStream.range(0, RECORDS).mapToObj(i -> ByteBuffer.wrap(value(i))).collect(Collectors.toList()),
                    records.stream().map(ConsumerRecord::value).collect(Collectors.toList()));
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

    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testNothingWritesIntoAHeaderThatTheDeserializerKeeps(CompressionType compression) throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(HeaderKeepingDeserializer.class)) {
            consumer.decodeAndOverwriteTheResponse(compression);
            List<Header> kept = new ArrayList<>(HeaderKeepingDeserializer.HEADERS);
            assertEquals(RECORDS, kept.size());
            for (int i = 0; i < RECORDS; i++)
                assertArrayEquals(value(i), kept.get(i).value());
        }
    }

    // What poll() returns if the copy and the deserializer of the application thread do not agree

    @Test
    public void testARecordThatOnlyTheCopyCannotReadIsReturned() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(FailingOnDecoderThreadDeserializer.class)) {
            consumer.predecode(newFetch(CompressionType.LZ4));
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), consumer.pollOffsets());
        }
    }

    @Test
    public void testARecordThatNobodyCanReadIsRaisedAfterTheRecordsBeforeIt() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(FailingAtRecordThreeDeserializer.class)) {
            consumer.predecode(newFetch(CompressionType.LZ4));
            assertEquals(List.of(0L, 1L, 2L), consumer.pollOffsets());
            assertEquals(3, assertThrows(RecordDeserializationException.class, consumer::pollOffsets).offset());
        }
    }

    @Test
    public void testARecordThatOnlyTheCopyCanReadIsReturned() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(FailingOnApplicationThreadDeserializer.class)) {
            consumer.predecode(newFetch(CompressionType.LZ4));
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), consumer.pollOffsets());
        }
    }

    @Test
    public void testAfterAPauseThatDropsTheDecodedRecordsTheApplicationThreadReadsThemAgain() throws Exception {
        try (ConsumerParts<byte[]> consumer = new ConsumerParts<>(FailingOnApplicationThreadDeserializer.class)) {
            CompletedFetch fetch = newFetch(CompressionType.LZ4);
            consumer.predecode(fetch);
            fetch.setAside(true);
            assertEquals(List.of(0L, 1L, 2L), consumer.pollOffsets());
            assertEquals(3, assertThrows(RecordDeserializationException.class, consumer::pollOffsets).offset());
        }
    }

    private static ConsumerConfig config(Class<?> valueDeserializer) {
        return config(ByteArrayDeserializer.class, valueDeserializer);
    }

    private static ConsumerConfig config(Class<?> keyDeserializer, Class<?> valueDeserializer) {
        return new ConsumerConfig(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9999",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer.getName()));
    }

    private static byte[] value(int i) {
        return ("value-" + i).getBytes(StandardCharsets.UTF_8);
    }

    private static boolean isRecordThree(byte[] data) {
        return Arrays.equals(data, value(3));
    }

    private static boolean onDecoderThread() {
        return Thread.currentThread().getName().startsWith("consumer-fetch-decoder-");
    }

    private static CompletedFetch newFetch(CompressionType compression) {
        return newFetch(ByteBuffer.allocate(SIZE), compression, true);
    }

    /** Two batches. Each record can have a header that has the same bytes as the value. */
    private static CompletedFetch newFetch(ByteBuffer buffer, CompressionType compression, boolean withHeaders) {
        ByteBuffer writable = buffer.duplicate();
        for (int first = 0; first < RECORDS; first += RECORDS_PER_BATCH) {
            try (MemoryRecordsBuilder builder = MemoryRecords.builder(writable, Compression.of(compression).build(),
                    TimestampType.CREATE_TIME, first)) {
                for (int i = first; i < first + RECORDS_PER_BATCH; i++)
                    builder.append(i, null, value(i),
                            withHeaders ? new Header[] {new RecordHeader("header", value(i))} : new Header[0]);
                builder.build();
            }
        }
        writable.flip();
        LogContext logContext = new LogContext();
        return new CompletedFetch(logContext.logger(CompletedFetch.class), assignedAtOffsetZero(), BufferSupplier.create(), TP,
                new FetchResponseData.PartitionData().setPartitionIndex(TP.partition())
                        .setRecords(MemoryRecords.readableRecords(writable)),
                mock(FetchMetricsAggregator.class), 0L);
    }

    private static ConsumerSubscriptionState assignedAtOffsetZero() {
        ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(new LogContext(), AutoOffsetResetStrategy.NONE);
        subscriptions.assignFromUser(Set.of(TP));
        subscriptions.seek(TP, 0);
        return subscriptions;
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(WAIT_MS, TimeUnit.MILLISECONDS));
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean done = false;
        while (!done) {
            try {
                done = latch.await(WAIT_MS, TimeUnit.MILLISECONDS);
                if (!done)
                    throw new IllegalStateException("the test did not go on");
            } catch (InterruptedException e) {
                // wait again
            }
        }
    }

    /** The parts of a consumer that know the deserializers. */
    private final class ConsumerParts<V> implements AutoCloseable {
        final Deserializers<byte[], V> deserializers;
        final FetchPredecoder<byte[], V> predecoder;
        private final FetchBuffer buffer = new FetchBuffer(new LogContext());
        private final FetchCollector<byte[], V> collector;

        ConsumerParts(Class<? extends Deserializer<V>> named) {
            this(config(named), null, null);
        }

        ConsumerParts(ConsumerConfig config, Deserializer<byte[]> passedKey, Deserializer<V> passedValue) {
            deserializers = new Deserializers<>(config, passedKey, passedValue, null);
            predecoder = FetchPredecoder.maybeCreate(config, FETCH_CONFIG, deserializers,
                    passedKey == null && passedValue == null, new DecodedBytesLimit(1024 * 1024));
            collector = new FetchCollector<>(new LogContext(), mock(ConsumerMetadata.class), assignedAtOffsetZero(), FETCH_CONFIG,
                    deserializers, mock(FetchMetricsManager.class), new MockTime());
        }

        /** Returns when a decoder thread has decoded the fetch. */
        void predecode(CompletedFetch fetch) throws InterruptedException {
            assertNotNull(predecoder);
            predecoder.submit(fetch);
            TestUtils.waitForCondition(() -> !fetch.isWaitingForDecoder(), WAIT_MS, "a decoder thread should take the fetch");
            CountDownLatch done = new CountDownLatch(1);
            if (!fetch.takeOwnershipOrNotify(done::countDown))
                await(done);
            buffer.add(fetch);
        }

        List<Long> pollOffsets() {
            return collector.collectFetch(buffer).records().getOrDefault(TP, List.of()).stream()
                    .map(ConsumerRecord::offset).collect(Collectors.toList());
        }

        /** Waits for the decoder thread that has the fetch. */
        List<ConsumerRecord<byte[], V>> takeAll(CompletedFetch fetch) throws InterruptedException {
            TestUtils.waitForCondition(() -> !fetch.isWaitingForDecoder(), WAIT_MS, "a decoder thread should take the fetch");
            CountDownLatch done = new CountDownLatch(1);
            if (!fetch.takeOwnershipOrNotify(done::countDown))
                await(done);
            List<ConsumerRecord<byte[], V>> records = fetch.fetchRecords(FETCH_CONFIG, deserializers, RECORDS);
            assertEquals(RECORDS, records.size());
            assertTrue(fetch.isExhausted());
            return records;
        }

        /** Reads the response to its end, as the consumer does with the only partition of a response. */
        List<ConsumerRecord<byte[], V>> decodeAndDrain(ByteBuffer response, CompressionType compression, boolean withHeaders)
                throws InterruptedException {
            CompletedFetch fetch = newFetch(response, compression, withHeaders);
            ReceiveBufferPool.Lease lease = new ReceiveBufferPool.Lease(pool);
            fetch.receiveLease(lease, response);
            lease.release();
            predecoder.submit(fetch);
            List<ConsumerRecord<byte[], V>> records = takeAll(fetch);
            fetch.drain();
            return records;
        }

        List<ConsumerRecord<byte[], V>> decodeAndOverwriteTheResponse(CompressionType compression) throws InterruptedException {
            List<ConsumerRecord<byte[], V>> records = decodeAndDrain(pool.tryAllocate(SIZE), compression, true);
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

    private abstract static class BytesDeserializerForTest implements Deserializer<byte[]> {
        @Override
        public byte[] deserialize(String topic, byte[] data) {
            return data;
        }
    }

    /** Records which threads call each instance. The first call of an instance waits until another one is called too. */
    public static final class CallerRecordingDeserializer implements Deserializer<byte[]> {
        static final Queue<CallerRecordingDeserializer> INSTANCES = new ConcurrentLinkedQueue<>();
        static volatile CountDownLatch allCalled;

        final Set<Thread> callers = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));

        public CallerRecordingDeserializer() {
            INSTANCES.add(this);
        }

        static void reset() {
            INSTANCES.clear();
            allCalled = new CountDownLatch(THREADS);
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            if (callers.isEmpty())
                allCalled.countDown();
            callers.add(Thread.currentThread());
            awaitUninterruptibly(allCalled);
            return data;
        }
    }

    /** Records the calls of each instance. The first instance is the one of the application thread. */
    public static final class LifecycleRecordingDeserializer implements Deserializer<byte[]> {
        static final Queue<LifecycleRecordingDeserializer> INSTANCES = new ConcurrentLinkedQueue<>();

        final List<Thread> closers = Collections.synchronizedList(new ArrayList<>());
        volatile int configured;
        volatile Thread caller;

        public LifecycleRecordingDeserializer() {
            INSTANCES.add(this);
        }

        static List<Thread> closers() {
            return INSTANCES.stream().flatMap(instance -> instance.closers.stream()).collect(Collectors.toList());
        }

        static List<Integer> closeCounts() {
            return INSTANCES.stream().map(instance -> instance.closers.size()).collect(Collectors.toList());
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            configured++;
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            caller = Thread.currentThread();
            return data;
        }

        @Override
        public void close() {
            closers.add(Thread.currentThread());
        }
    }

    /** The third instance cannot be configured. */
    public static final class ThirdCannotBeConfiguredDeserializer extends BytesDeserializerForTest {
        static final Queue<ThirdCannotBeConfiguredDeserializer> INSTANCES = new ConcurrentLinkedQueue<>();

        volatile int closed;

        public ThirdCannotBeConfiguredDeserializer() {
            INSTANCES.add(this);
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            if (INSTANCES.size() == 3)
                throw new KafkaException("cannot be configured");
        }

        @Override
        public void close() {
            closed++;
        }
    }

    /** Stays in its first call until the test lets it go on, whatever interrupts it. */
    public static final class BlockingDeserializer implements Deserializer<byte[]> {
        static volatile CountDownLatch called;
        static volatile CountDownLatch proceed;
        // opens when the instance that was called is closed
        static volatile CountDownLatch closed;

        private volatile boolean used;

        static void reset() {
            called = new CountDownLatch(1);
            proceed = new CountDownLatch(1);
            closed = new CountDownLatch(1);
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            used = true;
            called.countDown();
            awaitUninterruptibly(proceed);
            return data;
        }

        @Override
        public void close() {
            if (used)
                closed.countDown();
        }
    }

    /** Stays in its first call until it is interrupted, and keeps the interrupt. */
    public static final class InterruptKeepingDeserializer implements Deserializer<byte[]> {
        static volatile CountDownLatch called;
        static volatile CountDownLatch closed;
        static volatile boolean interruptedInCall;
        static volatile boolean interruptedInClose;

        private volatile boolean used;

        static void reset() {
            called = new CountDownLatch(1);
            closed = new CountDownLatch(1);
            interruptedInCall = false;
            interruptedInClose = false;
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            used = true;
            called.countDown();
            try {
                Thread.sleep(WAIT_MS);
            } catch (InterruptedException e) {
                interruptedInCall = true;
                Thread.currentThread().interrupt();
            }
            return data;
        }

        @Override
        public void close() {
            if (used) {
                interruptedInClose = Thread.currentThread().isInterrupted();
                closed.countDown();
            }
        }
    }

    /** A copy stays in close() until the test lets it go on. */
    public static final class BlockingCloseDeserializer extends BytesDeserializerForTest {
        // opens when all copies are in close()
        static volatile CountDownLatch closing;
        static volatile CountDownLatch proceed;
        static volatile CountDownLatch closed;

        static void reset() {
            closing = new CountDownLatch(THREADS);
            proceed = new CountDownLatch(1);
            closed = new CountDownLatch(THREADS);
        }

        @Override
        public void close() {
            if (onDecoderThread()) {
                closing.countDown();
                awaitUninterruptibly(proceed);
                closed.countDown();
            }
        }
    }

    /** As a key deserializer, a copy leaves an interrupt behind when it is closed. */
    public static final class InterruptLeavingDeserializer extends BytesDeserializerForTest {
        static final AtomicInteger INTERRUPTS = new AtomicInteger();

        @Override
        public void close() {
            if (onDecoderThread()) {
                INTERRUPTS.incrementAndGet();
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Records whether an interrupt reaches close() of a copy, before or while it waits. */
    public static final class CloseInterruptRecordingDeserializer extends BytesDeserializerForTest {
        // opens when all copies are in close()
        static volatile CountDownLatch closing;
        static volatile CountDownLatch proceed;
        static volatile CountDownLatch closed;
        static volatile boolean interrupted;

        static void reset() {
            closing = new CountDownLatch(THREADS);
            proceed = new CountDownLatch(0);
            closed = new CountDownLatch(THREADS);
            interrupted = false;
        }

        @Override
        public void close() {
            if (!onDecoderThread())
                return;
            closing.countDown();
            try {
                if (!proceed.await(WAIT_MS, TimeUnit.MILLISECONDS))
                    throw new IllegalStateException("the test did not go on");
            } catch (InterruptedException e) {
                interrupted = true;
            }
            closed.countDown();
        }
    }

    public static final class ClusterListeningDeserializer extends BytesDeserializerForTest implements ClusterResourceListener {
        @Override
        public void onUpdate(ClusterResource clusterResource) {
        }
    }

    public static final class MetricAddingDeserializer extends BytesDeserializerForTest implements Monitorable {
        @Override
        public void withPluginMetrics(PluginMetrics metrics) {
        }
    }

    public static final class HeaderKeepingDeserializer extends BytesDeserializerForTest {
        static final Queue<Header> HEADERS = new ConcurrentLinkedQueue<>();

        @Override
        public byte[] deserialize(String topic, Headers headers, byte[] data) {
            HEADERS.add(headers.lastHeader("header"));
            return data;
        }
    }

    public static final class FailingAtRecordThreeDeserializer implements Deserializer<byte[]> {
        @Override
        public byte[] deserialize(String topic, byte[] data) {
            if (isRecordThree(data))
                throw new IllegalArgumentException("record 3");
            return data;
        }
    }

    public static final class FailingOnDecoderThreadDeserializer implements Deserializer<byte[]> {
        @Override
        public byte[] deserialize(String topic, byte[] data) {
            if (isRecordThree(data) && onDecoderThread())
                throw new IllegalArgumentException("record 3");
            return data;
        }
    }

    public static final class FailingOnApplicationThreadDeserializer implements Deserializer<byte[]> {
        @Override
        public byte[] deserialize(String topic, byte[] data) {
            if (isRecordThree(data) && !onDecoderThread())
                throw new IllegalArgumentException("record 3");
            return data;
        }
    }
}
