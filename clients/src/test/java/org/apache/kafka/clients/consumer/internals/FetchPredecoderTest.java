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

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.internals.events.ApplicationEventHandler;
import org.apache.kafka.clients.consumer.internals.events.AsyncPollEvent;
import org.apache.kafka.clients.consumer.internals.events.CompletableEventReaper;
import org.apache.kafka.clients.consumer.internals.metrics.RebalanceCallbackMetricsManager;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Tests of decoding a fetch on a decoder thread. A test that needs a decode to be in flight passes a
 * {@link BlockingBufferSupplier} to {@link CompletedFetch#predecode}: the decoder stops when it starts to decompress
 * the second batch, after it has decoded the first one.
 */
public class FetchPredecoderTest {
    private static final TopicPartition TP = new TopicPartition("topic", 0);
    private static final TopicPartition PAUSED_TP = new TopicPartition("topic", 1);
    private static final int SIZE = 512 * 1024;
    private static final int RECORDS_PER_BATCH = 5;
    private static final long WAIT_MS = 30_000;
    // The time a call of the application thread may take. It is shorter than LONG_POLL.
    private static final long WAIT_FOR_CALL_MS = 10_000;
    private static final Duration LONG_POLL = Duration.ofSeconds(60);
    private static final DecodedBytesLimit NO_LIMIT = new DecodedBytesLimit(0);
    private static final List<Long> ALL_OFFSETS = List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
    // The ErrorDeserializer cannot read record 3.
    private static final IntFunction<byte[]> BOOM_AT_THREE = i -> (i == 3 ? "boom" : "value-" + i).getBytes();
    private static final FetchConfig CONFIG = new FetchConfig(
            ConsumerConfig.DEFAULT_FETCH_MIN_BYTES,
            ConsumerConfig.DEFAULT_FETCH_MAX_BYTES,
            ConsumerConfig.DEFAULT_FETCH_MAX_WAIT_MS,
            ConsumerConfig.DEFAULT_MAX_PARTITION_FETCH_BYTES,
            ConsumerConfig.DEFAULT_MAX_POLL_RECORDS,
            true,
            ConsumerConfig.DEFAULT_CLIENT_RACK,
            IsolationLevel.READ_UNCOMMITTED);

    private final ReceiveBufferPool pool = new ReceiveBufferPool(64 * 1024 * 1024);
    private final Deserializers<byte[], byte[]> bytes =
            new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);

    @AfterEach
    public void tearDown() {
        pool.close();
        bytes.close();
    }

    /**
     * drain() does not wait for a running decode. The decoder gives the part of the response back when it has stopped.
     * Otherwise the array could hold the next response while the decoder still reads it.
     */
    @Test
    public void testDrainLeavesTheReleaseOfTheResponseToTheRunningDecode() throws Exception {
        ByteBuffer response = pool.tryAllocate(SIZE);
        writeBatches(response, Compression.lz4().build(), 2, i -> ("value-" + i).getBytes());
        ReceiveBufferPool.Lease lease = spy(new ReceiveBufferPool.Lease(pool));
        CompletedFetch fetch = newFetch(response, mock(FetchMetricsAggregator.class), lease);
        BlockingBufferSupplier supplier = new BlockingBufferSupplier();

        Thread decoder = start(() -> fetch.predecode(CONFIG, bytes, supplier, NO_LIMIT));
        assertTrue(supplier.entered.await(WAIT_MS, TimeUnit.MILLISECONDS));
        join(start(fetch::drain));

        // only the creator of the lease has released it
        verify(lease, times(1)).release();
        assertTrue(pool.handedOut(response.array()));

        supplier.proceed.countDown();
        join(decoder);
        verify(lease, times(2)).release();
        // the decode was stopped before the end, so the array is not used again
        verify(lease).taint();
        assertTrue(fetch.isConsumed());
        assertTrue(fetch.fetchRecords(CONFIG, bytes, 10).isEmpty());
    }

    /** Two threads drop a fetch at the same moment while it is decoded. Both calls end, and the decoder cleans up. */
    @Test
    public void testTwoThreadsDrainWhileDecodeIsInFlight() throws Exception {
        for (int round = 0; round < 1000; round++) {
            CompletedFetch fetch = newFetch(i -> ("value-" + i).getBytes(), 2, Compression.lz4().build());
            FetchBuffer buffer = new FetchBuffer(new LogContext());
            buffer.add(fetch);
            BlockingBufferSupplier supplier = new BlockingBufferSupplier();
            Thread decoder = start(() -> fetch.predecode(CONFIG, bytes, supplier, NO_LIMIT));
            assertTrue(supplier.entered.await(WAIT_MS, TimeUnit.MILLISECONDS));

            AtomicInteger arrived = new AtomicInteger();
            Runnable drainWithTheOther = () -> {
                arrived.incrementAndGet();
                while (arrived.get() < 2)
                    Thread.onSpinWait();
                fetch.drain();
            };
            Thread first = start(drainWithTheOther);
            Thread second = start(drainWithTheOther);
            join(first);
            join(second);

            supplier.proceed.countDown();
            join(decoder);
            assertEquals(0, buffer.stats().undeliveredBytes.get());
        }
    }

    /**
     * A fetch that a decoder decoded and the application thread took to the end gives the array back, as it does
     * without a decoder.
     */
    @Test
    public void testFullyTakenPredecodedFetchGivesArrayBack() throws Exception {
        ByteBuffer response = pool.tryAllocate(SIZE);
        writeBatches(response, Compression.lz4().build(), 2, i -> ("value-" + i).getBytes());
        CompletedFetch fetch = newFetch(response, mock(FetchMetricsAggregator.class), new ReceiveBufferPool.Lease(pool));
        predecodeOnOtherThread(fetch, bytes);

        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        while (!fetch.isExhausted())
            records.addAll(fetch.fetchRecords(CONFIG, bytes, 3));
        fetch.drain();

        ByteBuffer next = pool.tryAllocate(SIZE);
        assertSame(response.array(), next.array());
        Arrays.fill(next.array(), (byte) 0x7F);
        assertEquals(2 * RECORDS_PER_BATCH, records.size());
        for (int i = 0; i < records.size(); i++) {
            assertEquals(i, records.get(i).offset());
            assertArrayEquals(("value-" + i).getBytes(), records.get(i).value());
        }
    }

    /**
     * A deserialization error that the decoder found is thrown by fetchRecords() at the same record, and in the
     * same call, as without a decoder.
     */
    @Test
    public void testDeserializationErrorFoundByDecoderIsThrownAtTheSameRecord() throws Exception {
        // IntegerDeserializer fails on offset 3: its value is not 4 bytes long
        IntFunction<byte[]> values = i -> i == 3 ? "bad".getBytes() : new byte[] {0, 0, 0, (byte) i};
        try (Deserializers<byte[], Integer> deserializers =
                     new Deserializers<>(new ByteArrayDeserializer(), new IntegerDeserializer(), null)) {
            List<String> expected = outcomes(newFetch(values, 1, Compression.lz4().build()), deserializers);
            assertEquals(List.of("records [0, 1] next 2", "records [2] next 3", "deserialization error at 3",
                    "deserialization error at 3", "deserialization error at 3"), expected);

            CompletedFetch fetch = newFetch(values, 1, Compression.lz4().build());
            predecodeOnOtherThread(fetch, deserializers);
            assertEquals(expected, outcomes(fetch, deserializers));
        }
    }

    /**
     * A corrupt batch that the decoder found is reported by fetchRecords() at the same record, with the same
     * message and cause, as without a decoder.
     */
    @Test
    public void testCorruptBatchFoundByDecoderIsThrownAtTheSameRecord() throws Exception {
        List<String> expected = outcomes(newCorruptFetch(), bytes);
        assertEquals("records [0, 1] next 2", expected.get(0));
        assertEquals("records [2, 3] next 4", expected.get(1));
        assertEquals("records [4] next 5", expected.get(2));
        assertTrue(expected.get(3).startsWith("KafkaException: Received exception when fetching the next record"), expected.get(3));
        assertTrue(expected.get(3).contains("Record batch for partition topic-0 at offset 5 is invalid"), expected.get(3));
        assertEquals(expected.get(3), expected.get(4));

        CompletedFetch fetch = newCorruptFetch();
        predecodeOnOtherThread(fetch, bytes);
        assertEquals(expected, outcomes(fetch, bytes));
    }

    /**
     * After a seek, the fetch is dropped while a decode is in flight. The application thread reads its own position
     * without waiting, and the position of the decode, which is ahead, never reaches it.
     */
    @Test
    public void testSeekWhileDecodeIsInFlight() throws Exception {
        FetchMetricsAggregator aggregator = mock(FetchMetricsAggregator.class);
        ByteBuffer response = pool.tryAllocate(SIZE);
        writeBatches(response, Compression.lz4().build(), 2, i -> ("value-" + i).getBytes());
        CompletedFetch fetch = newFetch(response, aggregator, new ReceiveBufferPool.Lease(pool));
        BlockingBufferSupplier supplier = new BlockingBufferSupplier();

        Thread decoder = start(() -> fetch.predecode(CONFIG, bytes, supplier, NO_LIMIT));
        // the decoder has decoded the first batch, offsets 0 to 4
        assertTrue(supplier.entered.await(WAIT_MS, TimeUnit.MILLISECONDS));

        // The application has sought to offset 5. As FetchCollector does, it compares the position with the
        // offset of the fetch, and it does not match.
        assertEquals(0, fetch.nextFetchOffset());
        assertFalse(fetch.isExhausted());
        join(start(fetch::drain));

        supplier.proceed.countDown();
        join(decoder);
        assertTrue(fetch.fetchRecords(CONFIG, bytes, 10).isEmpty());
        assertEquals(0, fetch.nextFetchOffset());
        // none of the decoded records was handed out
        verify(aggregator).record(TP, 0, 0);
    }

    /**
     * When the application took only part of a predecoded fetch, drain() records the same bytes and records as
     * without a decoder. The records have different sizes, so an estimate of the bytes would not match.
     */
    @Test
    public void testPartialConsumeThenDrainRecordsTheSameMetrics() throws Exception {
        IntFunction<byte[]> values = i -> new byte[10 + 37 * i];
        int[] expected = partialConsumeMetrics(values, false);
        assertEquals(3, expected[1]);
        assertArrayEquals(expected, partialConsumeMetrics(values, true));
    }

    /**
     * Before close, a submitted fetch is decoded on a decoder thread. After close, submit() discards the fetch and
     * the application thread decodes it.
     */
    @Test
    public void testSubmitDecodesOnDecoderThreadUntilClosed() throws Exception {
        ThreadRecordingDeserializer values = new ThreadRecordingDeserializer(2 * RECORDS_PER_BATCH);
        try (Deserializers<byte[], byte[]> deserializers = new Deserializers<>(new ByteArrayDeserializer(), values, null)) {
            FetchPredecoder<byte[], byte[]> predecoder = new FetchPredecoder<>(CONFIG, deserializers, 1, new DecodedBytesLimit(32 * 1024 * 1024));
            CompletedFetch before = newFetch(i -> ("value-" + i).getBytes(), 2, Compression.lz4().build());
            predecoder.submit(before);
            // all values are deserialized before the application thread asks for them
            assertTrue(values.calls.await(WAIT_MS, TimeUnit.MILLISECONDS));
            // the decode ends shortly after its last value
            assertEquals(ALL_OFFSETS, readAll(before, deserializers));
            assertDecodedOnDecoderThreads(values.threads);

            predecoder.close();
            values.threads.clear();
            CompletedFetch after = newFetch(i -> ("value-" + i).getBytes(), 2, Compression.lz4().build());
            predecoder.submit(after);

            assertEquals(2 * RECORDS_PER_BATCH, after.fetchRecords(CONFIG, deserializers, 100).size());
            assertTrue(after.isExhausted());
            assertEquals(Set.of(Thread.currentThread().getName()), values.threads);
        }
    }

    @Test
    public void testDecoderThreadsDecodeBufferedFetches() throws Exception {
        ThreadRecordingDeserializer values = new ThreadRecordingDeserializer(3 * RECORDS_PER_BATCH);
        try (Deserializers<byte[], byte[]> deserializers = new Deserializers<>(new ByteArrayDeserializer(), values, null)) {
            FetchPredecoder<byte[], byte[]> predecoder = new FetchPredecoder<>(CONFIG, deserializers, 2, new DecodedBytesLimit(32 * 1024 * 1024));
            try {
                FetchBuffer buffer = new FetchBuffer(new LogContext());
                List<CompletedFetch> submitted = new ArrayList<>();
                buffer.setAddListener(fetch -> {
                    submitted.add(fetch);
                    predecoder.submit(fetch);
                });
                CompletedFetch fetch = newFetch(i -> ("value-" + i).getBytes(), 3, Compression.lz4().build());
                buffer.add(fetch);
                // a fetch that is put back is not new, so the listener is not told
                buffer.addAll(List.of(newFetch(i -> new byte[0], 1, Compression.NONE)));
                assertEquals(List.of(fetch), submitted);

                // the application thread starts only after a decoder thread has deserialized every value
                assertTrue(values.calls.await(WAIT_MS, TimeUnit.MILLISECONDS));
                List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
                while (!fetch.isExhausted())
                    records.addAll(fetch.fetchRecords(CONFIG, deserializers, 4));
                assertEquals(3 * RECORDS_PER_BATCH, records.size());
                for (int i = 0; i < records.size(); i++)
                    assertArrayEquals(("value-" + i).getBytes(), records.get(i).value());
                assertDecodedOnDecoderThreads(values.threads);
                buffer.close();
            } finally {
                predecoder.close();
            }
        }
    }

    /** An Error found by a decoder ends the same call of fetchRecords() as without a decoder. */
    @Test
    public void testErrorFoundByDecoderIsThrownByTheSameCall() throws Exception {
        try (Deserializers<byte[], byte[]> deserializers =
                     new Deserializers<>(new ByteArrayDeserializer(), new ErrorDeserializer(), null)) {
            List<String> expected = List.of("records [0, 1] next 2", "TestError: boom", "TestError: boom", "TestError: boom", "TestError: boom");
            assertEquals(expected, outcomes(newFetch(BOOM_AT_THREE, 1, Compression.lz4().build()), deserializers));

            CompletedFetch fetch = newFetch(BOOM_AT_THREE, 1, Compression.lz4().build());
            predecodeOnOtherThread(fetch, deserializers);
            assertEquals(expected, outcomes(fetch, deserializers));
        }
    }

    /** An exception that is not a KafkaException, found by a decoder, ends the same call as without a decoder. */
    @Test
    public void testOtherExceptionFoundByDecoderIsThrownByTheSameCall() throws Exception {
        IntFunction<byte[]> values = i -> ("value-" + i).getBytes();
        List<String> expected = outcomes(newFetch(values, 2, Compression.lz4().build(), new FailingReleaseBufferSupplier()), bytes);
        assertEquals("records [2, 3] next 4", expected.get(1));
        assertEquals("IllegalStateException: release failed", expected.get(2));

        CompletedFetch fetch = newFetch(values, 2, Compression.lz4().build());
        join(start(() -> fetch.predecode(CONFIG, bytes, new FailingReleaseBufferSupplier(), NO_LIMIT)));
        assertEquals(expected, outcomes(fetch, bytes));
    }

    @Test
    public void testAPollThatFailsWithAnErrorDoesNotMoveThePosition() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByDecoder(ConsumerConfig.DEFAULT_MAX_POLL_RECORDS)) {
            assertThrows(TestError.class, failing::poll);
            assertEquals(0, failing.position());
        }
    }

    @Test
    public void testAFetchThatFailedWithAnErrorIsDroppedSoThatItIsFetchedAgain() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByDecoder(ConsumerConfig.DEFAULT_MAX_POLL_RECORDS)) {
            assertThrows(TestError.class, failing::poll);
            assertEquals(List.of(), failing.poll());
            assertTrue(failing.fetch.isConsumed());
            assertEquals(0, failing.position());
        }
    }

    @Test
    public void testAPollThatEndsBeforeTheErrorReturnsItsRecords() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByDecoder(3)) {
            assertEquals(List.of(0L, 1L, 2L), failing.poll());
            assertEquals(3, failing.position());
            assertThrows(TestError.class, failing::poll);
            assertEquals(3, failing.position());
        }
    }

    @Test
    public void testAPollThatFailsAfterTheLastDecodedRecordDoesNotMoveThePosition() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByApplicationThread(ConsumerConfig.DEFAULT_MAX_POLL_RECORDS)) {
            assertThrows(TestError.class, failing::poll);
            assertEquals(0, failing.position());
        }
    }

    @Test
    public void testAPollThatEndsAtTheLastDecodedRecordReturnsTheDecodedRecords() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByApplicationThread(3)) {
            assertEquals(List.of(0L, 1L, 2L), failing.poll());
            assertEquals(3, failing.position());
            assertThrows(TestError.class, failing::poll);
            assertEquals(3, failing.position());
        }
    }

    @Test
    public void testTheRecordsBeforeAnErrorAreReturnedWhenTheyAreFetchedAgain() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByApplicationThread(ConsumerConfig.DEFAULT_MAX_POLL_RECORDS)) {
            assertThrows(TestError.class, failing::poll);
            failing.buffer.add(newFetch(i -> ("value-" + i).getBytes(), 1, Compression.lz4().build()));
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), failing.poll());
        }
    }

    @Test
    public void testSeekToTheRecordThatFailedReadsItAgain() throws Exception {
        try (FailingFetch failing = FailingFetch.foundByApplicationThread(ConsumerConfig.DEFAULT_MAX_POLL_RECORDS)) {
            assertThrows(TestError.class, failing::poll);
            failing.subscriptions.seek(TP, 3);
            failing.deserializer.repaired = true;
            assertEquals(List.of(3L, 4L), failing.poll());
        }
    }

    /** One call returns the records of the decoder and those after them, which the application thread decodes. */
    @Test
    public void testRecordsOfBothThreadsAreTakenTogether() throws Exception {
        CompletedFetch fetch = newFetch(i -> ("value-" + i).getBytes(), 2, Compression.lz4().build());
        join(start(() -> fetch.predecode(CONFIG, bytes, BufferSupplier.create(), roomForThreeRecords())));
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L), offsets(fetch.fetchRecords(CONFIG, bytes, 7)));
        assertEquals(7, fetch.nextFetchOffset());
    }

    @Test
    public void testAnUnreadableRecordAfterTheDecodedRecordsIsRaisedByTheNextCall() throws Exception {
        CompletedFetch fetch = newCorruptFetch();
        join(start(() -> fetch.predecode(CONFIG, bytes, BufferSupplier.create(), roomForThreeRecords())));
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), offsets(fetch.fetchRecords(CONFIG, bytes, 10)));
        assertThrows(KafkaException.class, () -> fetch.fetchRecords(CONFIG, bytes, 10));
    }

    @Test
    public void testAnUnreadableRecordFoundByDecoderIsRaisedByTheNextCall() throws Exception {
        CompletedFetch fetch = newCorruptFetch();
        predecodeOnOtherThread(fetch, bytes);
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), offsets(fetch.fetchRecords(CONFIG, bytes, 10)));
        assertThrows(KafkaException.class, () -> fetch.fetchRecords(CONFIG, bytes, 10));
    }

    // for records with a value as short as "value-0"
    private static DecodedBytesLimit roomForThreeRecords() {
        return new DecodedBytesLimit(3 * (CompletedFetch.RECORD_OVERHEAD_BYTES + 25));
    }

    /**
     * A seek makes a fetch stale while it waits for a decoder. The fetch is thrown away, and then no decoder decodes
     * it, its part of the response is released, and its metrics are recorded once.
     */
    @Test
    public void testSeekCancelsTheQueuedDecodeOfTheOldPosition() throws Exception {
        ConsumerSubscriptionState subscriptions = assignedAtOffsetZero();
        assertStaleFetchIsNotDecoded(subscriptions, () -> subscriptions.seek(TP, 100));
    }

    @Test
    public void testReassignmentCancelsTheQueuedDecodeOfTheOldAssignment() throws Exception {
        ConsumerSubscriptionState subscriptions = assignedAtOffsetZero();
        assertStaleFetchIsNotDecoded(subscriptions, () -> {
            subscriptions.assignFromUser(Set.of(new TopicPartition("topic", 1)));
            subscriptions.assignFromUser(Set.of(TP));
        });
    }

    private void assertStaleFetchIsNotDecoded(ConsumerSubscriptionState subscriptions, Runnable makeStale) throws Exception {
        BlockedDecoder blockedDecoder = new BlockedDecoder();
        try {
            FetchBuffer buffer = new FetchBuffer(new LogContext());
            buffer.setAddListener(blockedDecoder.predecoder::submit);
            FetchMetricsAggregator staleMetrics = mock(FetchMetricsAggregator.class);
            ByteBuffer response = pool.tryAllocate(SIZE);
            writeBatches(response, Compression.NONE, 1, i -> "stale".getBytes());
            ReceiveBufferPool.Lease staleLease = spy(new ReceiveBufferPool.Lease(pool));
            buffer.add(newFetch(response, staleMetrics, staleLease));
            assertEquals(1, blockedDecoder.predecoder.queuedDecodes());

            makeStale.run();
            assertTrue(collector(subscriptions, blockedDecoder.deserializers).collectFetch(buffer).isEmpty());

            assertEquals(0, blockedDecoder.predecoder.queuedDecodes());
            // once by the creator of the lease and once by the stale fetch
            verify(staleLease, times(2)).release();
            verify(staleMetrics, times(1)).record(TP, 0, 0);
            blockedDecoder.unblock();
            // there is one decoder thread, so the stale fetch would have been decoded before this one
            blockedDecoder.decode("fresh");
            assertFalse(blockedDecoder.values.decoded.contains("stale"));
        } finally {
            blockedDecoder.close();
        }
    }

    /** The application thread decodes a fetch that still waits for a decoder. The decoder has nothing left to do. */
    @Test
    public void testFetchDecodedByTheApplicationThreadLeavesTheQueue() throws Exception {
        BlockedDecoder blockedDecoder = new BlockedDecoder();
        try {
            CompletedFetch fetch = newFetch(i -> "queued".getBytes(), 1, Compression.NONE);
            blockedDecoder.predecoder.submit(fetch);
            assertEquals(1, blockedDecoder.predecoder.queuedDecodes());

            assertEquals(RECORDS_PER_BATCH, fetch.fetchRecords(CONFIG, blockedDecoder.deserializers, 100).size());

            assertEquals(0, blockedDecoder.predecoder.queuedDecodes());
        } finally {
            blockedDecoder.close();
        }
    }

    /**
     * A stalled decoder and a response with many small partitions: every fetch waits in the queue, and it leaves the
     * queue when the application thread takes it. So the queue never holds more than the buffer does.
     */
    @Test
    public void testQueueHoldsAllBufferedFetchesAndNoOthers() throws Exception {
        BlockedDecoder stalledDecoder = new BlockedDecoder();
        try (FetchBuffer buffer = new FetchBuffer(new LogContext())) {
            buffer.setAddListener(stalledDecoder.predecoder::submit);
            ManySmallPartitions partitions = new ManySmallPartitions(2000);
            partitions.fetches.forEach(buffer::add);
            assertEquals(2000, stalledDecoder.predecoder.queuedDecodes());

            for (int left = 1999; left >= 0; left--) {
                assertEquals(List.of(0L, 1L, 2L, 3L, 4L),
                        offsets(buffer.poll().fetchRecords(CONFIG, stalledDecoder.deserializers, 100)));
                assertEquals(left, stalledDecoder.predecoder.queuedDecodes());
            }
        } finally {
            stalledDecoder.close();
        }
    }

    /** A decode takes longer than the poll. The poll still ends on time, and no record is lost. */
    @Test
    public void testPollEndsOnTimeWhileADecodeIsRunning() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode(); PollingConsumer consumer = new PollingConsumer(runningDecode)) {
            assertEquals(List.of(), offsets(consumer.poll(Duration.ofMillis(50)).get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
            assertEquals(List.of(), offsets(consumer.poll(Duration.ZERO).get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));

            runningDecode.unblock();
            assertEquals(ALL_OFFSETS, offsets(consumer.poll(LONG_POLL).get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
        }
    }

    /** The end of a decode ends the wait of the poll, long before the poll times out. */
    @Test
    public void testPollReturnsTheRecordsWhenTheRunningDecodeIsDone() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode(); PollingConsumer consumer = new PollingConsumer(runningDecode)) {
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            runningDecode.unblock();
            assertEquals(ALL_OFFSETS, offsets(poll.get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
        }
    }

    @Test
    public void testWakeupEndsAPollThatWaitsForARunningDecode() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode(); PollingConsumer consumer = new PollingConsumer(runningDecode)) {
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            consumer.consumer.wakeup();
            assertInstanceOf(WakeupException.class, failureOf(poll));

            runningDecode.unblock();
            assertEquals(ALL_OFFSETS, offsets(consumer.poll(LONG_POLL).get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
        }
    }

    @Test
    public void testInterruptEndsAPollThatWaitsForARunningDecode() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode(); PollingConsumer consumer = new PollingConsumer(runningDecode)) {
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            consumer.application.interrupt();
            assertInstanceOf(InterruptException.class, failureOf(poll));

            runningDecode.unblock();
            assertEquals(ALL_OFFSETS, offsets(consumer.poll(LONG_POLL).get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
        }
    }

    /** The only buffered data is of a paused partition. The poll waits until another partition gets data. */
    @Test
    public void testNewDataEndsAPollThatWaitsBesideAPausedPartition() throws Exception {
        PausedPartition paused = new PausedPartition();
        try (PollingConsumer consumer = new PollingConsumer(paused)) {
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            paused.buffer.add(newFetch(i -> ("value-" + i).getBytes(), 2, Compression.NONE));
            assertEquals(ALL_OFFSETS, offsets(poll.get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
            consumer.assertFewCollections();
        }
    }

    @Test
    public void testWakeupEndsAPollThatWaitsBesideAPausedPartition() throws Exception {
        try (PollingConsumer consumer = new PollingConsumer(new PausedPartition())) {
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            consumer.consumer.wakeup();
            assertInstanceOf(WakeupException.class, failureOf(poll));
            consumer.assertFewCollections();
        }
    }

    @Test
    public void testInterruptEndsAPollThatWaitsBesideAPausedPartition() throws Exception {
        try (PollingConsumer consumer = new PollingConsumer(new PausedPartition())) {
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            consumer.application.interrupt();
            assertInstanceOf(InterruptException.class, failureOf(poll));
            consumer.assertFewCollections();
        }
    }

    /** The data of a paused partition is in front of a fetch that is being decoded. The poll waits for the decode. */
    @Test
    public void testPollWaitsForARunningDecodeBehindAPausedPartition() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode(); PollingConsumer consumer = new PollingConsumer(runningDecode)) {
            consumer.pauseWithDataInFront(runningDecode.buffer);
            FutureTask<ConsumerRecords<byte[], byte[]>> poll = consumer.poll(LONG_POLL);
            consumer.awaitWaitingPoll();

            runningDecode.unblock();
            assertEquals(ALL_OFFSETS, offsets(poll.get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)));
            consumer.assertFewCollections();
        }
    }

    /**
     * close() does not wait until a running decode is done. The decoder may still read the response, so the array of
     * the response is released only when the decoder has stopped. A queued decode never starts.
     */
    @Test
    public void testCloseDoesNotWaitForTheEndOfARunningDecode() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode(); PollingConsumer consumer = new PollingConsumer(runningDecode)) {
            runningDecode.buffer.add(newFetch(i -> "queued".getBytes(), 1, Compression.NONE));

            consumer.startClose().get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS);

            // only the creator of the lease has released it
            verify(runningDecode.lease, times(1)).release();
            assertTrue(pool.handedOut(runningDecode.response.array()));

            runningDecode.unblock();
            // the second call is the one of the fetch that was decoded
            verify(runningDecode.lease, timeout(WAIT_MS).times(2)).release();
            assertFalse(pool.handedOut(runningDecode.response.array()));
            assertFalse(runningDecode.values.decoded.contains("queued"));
        }
    }

    /** Closing the decoder stops a running decode at the next record. The application thread can decode the rest. */
    @Test
    public void testStoppedDecodeIsContinuedByTheApplicationThread() throws Exception {
        try (RunningDecode runningDecode = new RunningDecode()) {
            Thread closer = start(runningDecode.predecoder::close);
            TestUtils.waitForCondition(() -> closer.getState() == Thread.State.TIMED_WAITING, WAIT_MS,
                    "close() should wait for the decoder thread");
            runningDecode.unblock();
            join(closer);
            int decodedByDecoder = runningDecode.values.calls.get();
            assertTrue(decodedByDecoder < ALL_OFFSETS.size(), decodedByDecoder + " records were decoded");

            List<Long> offsets = new ArrayList<>();
            while (!runningDecode.fetch.isExhausted())
                offsets.addAll(offsets(runningDecode.fetch.fetchRecords(CONFIG, runningDecode.deserializers, 100)));
            assertEquals(ALL_OFFSETS, offsets);
        }
    }

    private static List<Long> offsets(ConsumerRecords<?, ?> records) {
        return records.records(TP).stream().map(ConsumerRecord::offset).collect(Collectors.toList());
    }

    private static Throwable failureOf(FutureTask<?> call) {
        return assertThrows(ExecutionException.class, () -> call.get(WAIT_FOR_CALL_MS, TimeUnit.MILLISECONDS)).getCause();
    }

    /**
     * The application does not read. All decoder threads together decode no more than the limit, and then they wait.
     * The application thread can still decode a fetch itself, and it gets every record in the end.
     */
    @Test
    public void testDecodersStopAtTheLimitOfDecodedBytes() throws Exception {
        long limit = 32 * 1024 * 1024;
        LargeValues largeValues = new LargeValues();
        FetchPredecoder<byte[], byte[]> predecoder = new FetchPredecoder<>(CONFIG, largeValues.deserializers, 2, new DecodedBytesLimit(32 * 1024 * 1024));
        try {
            List<CompletedFetch> fetches = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
                CompletedFetch fetch = newFetch(offset -> new byte[LargeValues.VALUE_BYTES], 1, Compression.lz4().build());
                fetches.add(fetch);
                predecoder.submit(fetch);
            }
            TestUtils.waitForCondition(() -> largeValues.decodedBytes.get() > limit
                            || predecoder.queuedDecodes() > 0 && allDecoderThreadsWait(), WAIT_MS,
                    "the decoders should stop at the limit");
            assertTrue(largeValues.decodedBytes.get() <= limit, largeValues.decodedBytes.get() + " bytes were decoded");

            // the last fetch is not decoded yet, and the first ones are not read, so the decoders still have no room
            Collections.reverse(fetches);
            for (CompletedFetch fetch : fetches)
                assertEquals(List.of(0L, 1L, 2L, 3L, 4L), readAll(fetch, largeValues.deserializers));
        } finally {
            predecoder.close();
            largeValues.deserializers.close();
        }
    }

    /** A decoder has room for a part of the fetch only. The application thread decodes the rest, and nothing is lost. */
    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testTheApplicationThreadDecodesTheRecordsThatDoNotFitIntoTheLimit(CompressionType compression) throws Exception {
        IntFunction<byte[]> values = i -> ("value-" + i).getBytes();
        DecodedBytesLimit roomForSomeRecords = roomForThreeRecords();
        CompletedFetch fetch = newFetch(values, 2, Compression.of(compression).build());
        FetchBuffer buffer = new FetchBuffer(new LogContext());
        FetchBufferStats stats = buffer.stats();
        buffer.add(fetch);
        join(start(() -> fetch.predecode(CONFIG, bytes, BufferSupplier.create(), roomForSomeRecords)));
        assertEquals(1, stats.decodedLimitCount.get());
        assertEquals(fetch.sizeInBytes + roomForSomeRecords.reserved(), stats.undeliveredBytes.get());

        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        while (!fetch.isExhausted())
            records.addAll(fetch.fetchRecords(CONFIG, bytes, 3));
        assertEquals(0, roomForSomeRecords.reserved());
        assertEquals(fetch.sizeInBytes, stats.undeliveredBytes.get());
        assertEquals(ALL_OFFSETS, offsets(records));
        for (int i = 0; i < records.size(); i++)
            assertArrayEquals(values.apply(i), records.get(i).value());

        long recordBytes = applicationDecodedBytes(newFetch(values, 2, Compression.of(compression).build()));
        long left = stats.applicationDecodedBytes.get();
        assertTrue(left > 0 && left < recordBytes, left + " of " + recordBytes + " bytes were decoded by the application thread");
        assertTrue(recordBytes - left <= 3 * 25, "the decoder decoded more than the limit");
    }

    // The application thread decodes the whole fetch.
    private long applicationDecodedBytes(CompletedFetch fetch) {
        FetchBuffer buffer = new FetchBuffer(new LogContext());
        buffer.add(fetch);
        while (!fetch.isExhausted())
            fetch.fetchRecords(CONFIG, bytes, 3);
        return buffer.stats().applicationDecodedBytes.get();
    }

    /** The peak has the compressed and the decoded bytes, and each period has its own. */
    @Test
    public void testPeakOfUndeliveredBytes() throws Exception {
        FetchBuffer buffer = new FetchBuffer(new LogContext());
        FetchBufferStats stats = buffer.stats();
        CompletedFetch first = newFetch(i -> new byte[1000], 2, Compression.lz4().build());
        CompletedFetch second = newFetch(i -> new byte[1000], 2, Compression.lz4().build());
        DecodedBytesLimit limit = new DecodedBytesLimit(1024 * 1024);
        buffer.add(first);
        buffer.add(second);
        join(start(() -> first.predecode(CONFIG, bytes, BufferSupplier.create(), limit)));

        long all = first.sizeInBytes + second.sizeInBytes + limit.reserved();
        assertEquals(all, stats.undeliveredBytes.get());
        assertTrue(stats.undeliveredPeakBytes.get() >= all);

        // Fetches that are set aside and put back are not counted again.
        buffer.putBack(List.of(buffer.poll()));
        assertEquals(all, stats.undeliveredBytes.get());

        stats.takeUndeliveredPeakBytes();
        first.drain();
        first.drain();
        assertEquals(second.sizeInBytes, stats.undeliveredBytes.get());
        assertEquals(all, stats.takeUndeliveredPeakBytes());
        assertEquals(second.sizeInBytes, stats.takeUndeliveredPeakBytes());

        buffer.close();
        assertEquals(0, stats.undeliveredBytes.get());
    }

    /** Taking a page gives back the room of its records, and dropping the fetch gives back the rest. */
    @Test
    public void testTakenAndDroppedRecordsGiveTheirRoomBack() throws Exception {
        DecodedBytesLimit limit = new DecodedBytesLimit(1024 * 1024);
        CompletedFetch fetch = newFetch(i -> new byte[1000], 2, Compression.lz4().build());
        join(start(() -> fetch.predecode(CONFIG, bytes, BufferSupplier.create(), limit)));
        long allRecords = limit.reserved();
        assertTrue(allRecords > 10_000, allRecords + " bytes are reserved");

        fetch.fetchRecords(CONFIG, bytes, 4);
        long sixRecords = limit.reserved();
        assertEquals(allRecords * 6 / 10, sixRecords, 10);

        fetch.drain();
        assertEquals(0, limit.reserved());
    }

    @Test
    public void testTheOverheadOptionCountsForEachRecordOfADeserializerOfTheUser() throws Exception {
        try (Deserializers<byte[], byte[]> custom = new Deserializers<>(new ByteArrayDeserializer(), new ErrorDeserializer(), null)) {
            long before = reservedForFiveRecords(custom);
            assertEquals(before + 5 * (671 - CompletedFetch.RECORD_OVERHEAD_BYTES),
                    withOverheadOption(() -> reservedForFiveRecords(custom)));
        }
    }

    @Test
    public void testTheOverheadOptionDoesNotCountForBuiltInDeserializers() throws Exception {
        assertEquals(reservedForFiveRecords(bytes), withOverheadOption(() -> reservedForFiveRecords(bytes)));
    }

    @Test
    public void testTakenRecordsGiveTheirOverheadOptionBack() throws Exception {
        try (Deserializers<byte[], byte[]> custom = new Deserializers<>(new ByteArrayDeserializer(), new ErrorDeserializer(), null)) {
            DecodedBytesLimit limit = new DecodedBytesLimit(1024 * 1024);
            CompletedFetch fetch = newFetch(i -> new byte[1000], 1, Compression.NONE);
            withOverheadOption(() -> {
                join(start(() -> fetch.predecode(CONFIG, custom, BufferSupplier.create(), limit)));
                return null;
            });
            long fiveRecords = limit.reserved();
            fetch.fetchRecords(CONFIG, custom, 2);
            assertEquals(fiveRecords * 3 / 5, limit.reserved(), 10);
            fetch.fetchRecords(CONFIG, custom, 3);
            assertEquals(0, limit.reserved());
        }
    }

    private static long reservedForFiveRecords(Deserializers<?, ?> deserializers) throws InterruptedException {
        DecodedBytesLimit limit = new DecodedBytesLimit(1024 * 1024);
        CompletedFetch fetch = newFetch(i -> new byte[1000], 1, Compression.NONE);
        join(start(() -> fetch.predecode(CONFIG, deserializers, BufferSupplier.create(), limit)));
        return limit.reserved();
    }

    private static <T> T withOverheadOption(Callable<T> callable) throws Exception {
        String before = System.setProperty("c3x.customRecordOverhead", "671");
        try {
            return callable.call();
        } finally {
            if (before == null)
                System.clearProperty("c3x.customRecordOverhead");
            else
                System.setProperty("c3x.customRecordOverhead", before);
        }
    }

    /** The application keeps the first page of a fetch. The other records can still be collected. */
    @ParameterizedTest
    @ValueSource(ints = {5, 500})
    public void testAPageThatTheApplicationKeepsDoesNotKeepTheOtherRecords(int maxPollRecords) throws Exception {
        FetchConfig config = configWithMaxPollRecords(maxPollRecords);
        CompletedFetch fetch = newFetch(i -> ("value-" + i).getBytes(), 2, Compression.lz4().build());
        join(start(() -> fetch.predecode(config, bytes, BufferSupplier.create(), NO_LIMIT)));

        List<ConsumerRecord<byte[], byte[]>> firstPage = fetch.fetchRecords(config, bytes, 5);
        WeakReference<ConsumerRecord<byte[], byte[]>> laterRecord =
                new WeakReference<>(fetch.fetchRecords(config, bytes, 5).get(0));
        fetch.drain();

        TestUtils.waitForCondition(() -> {
            System.gc();
            return laterRecord.get() == null;
        }, WAIT_MS, "a record of the second page should be collected");
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), offsets(firstPage));
    }

    /**
     * After a poll that took a part of a page, each later poll still gets all its records from one call, although they
     * are in two pages. With one call per page, each poll would do the work of a call twice.
     */
    @Test
    public void testRecordsOfTwoPagesAreTakenTogether() throws Exception {
        FetchConfig config = configWithMaxPollRecords(4);
        DecodedBytesLimit limit = new DecodedBytesLimit(1024 * 1024);
        CompletedFetch fetch = newFetch(i -> new byte[1000], 2, Compression.NONE);
        join(start(() -> fetch.predecode(config, bytes, BufferSupplier.create(), limit)));
        long allRecords = limit.reserved();

        assertEquals(List.of(0L, 1L, 2L), offsets(fetch.fetchRecords(config, bytes, 3)));
        assertEquals(List.of(3L, 4L, 5L, 6L), offsets(fetch.fetchRecords(config, bytes, 4)));
        assertEquals(7, fetch.nextFetchOffset());
        assertEquals(allRecords * 3 / 10, limit.reserved(), 10);
        assertEquals(List.of(7L, 8L, 9L), offsets(fetch.fetchRecords(config, bytes, 4)));
        assertEquals(0, limit.reserved());
    }

    private static <K, V> List<Long> readAll(CompletedFetch fetch, Deserializers<K, V> deserializers) throws InterruptedException {
        List<Long> offsets = new ArrayList<>();
        TestUtils.waitForCondition(() -> {
            offsets.addAll(offsets(fetch.fetchRecords(CONFIG, deserializers, 100)));
            return fetch.isExhausted();
        }, WAIT_MS, "the fetch should be read to its end");
        fetch.drain();
        return offsets;
    }

    private static FetchConfig configWithMaxPollRecords(int maxPollRecords) {
        return new FetchConfig(CONFIG.minBytes, CONFIG.maxBytes, CONFIG.maxWaitMs, CONFIG.fetchSize, maxPollRecords,
                CONFIG.checkCrcs, CONFIG.clientRackId, CONFIG.isolationLevel);
    }

    private static ConsumerSubscriptionState assignedAtOffsetZero() {
        ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(new LogContext(), AutoOffsetResetStrategy.NONE);
        subscriptions.assignFromUser(Set.of(TP));
        subscriptions.seek(TP, 0);
        return subscriptions;
    }

    private static <K, V> FetchCollector<K, V> collector(ConsumerSubscriptionState subscriptions, Deserializers<K, V> deserializers) {
        return new FetchCollector<>(new LogContext(), mock(ConsumerMetadata.class), subscriptions, CONFIG, deserializers,
                mock(FetchMetricsManager.class), new MockTime());
    }

    private static boolean allDecoderThreadsWait() {
        List<Thread> decoders = Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("consumer-fetch-decoder-"))
                .collect(Collectors.toList());
        return !decoders.isEmpty() && decoders.stream().allMatch(thread -> thread.getState() == Thread.State.WAITING);
    }

    private static void assertDecodedOnDecoderThreads(Set<String> threads) {
        assertFalse(threads.isEmpty());
        for (String thread : threads)
            assertTrue(thread.startsWith("consumer-fetch-decoder-"), thread);
    }

    private static List<Long> offsets(List<? extends ConsumerRecord<?, ?>> records) {
        return records.stream().map(ConsumerRecord::offset).collect(Collectors.toList());
    }

    private int[] partialConsumeMetrics(IntFunction<byte[]> values, boolean predecode) throws Exception {
        FetchMetricsAggregator aggregator = mock(FetchMetricsAggregator.class);
        ByteBuffer buffer = ByteBuffer.allocate(SIZE);
        writeBatches(buffer, Compression.lz4().build(), 2, values);
        CompletedFetch fetch = newFetch(buffer, aggregator, null);
        if (predecode)
            predecodeOnOtherThread(fetch, bytes);
        assertEquals(3, fetch.fetchRecords(CONFIG, bytes, 3).size());
        fetch.drain();

        ArgumentCaptor<Integer> bytesRead = ArgumentCaptor.forClass(Integer.class);
        ArgumentCaptor<Integer> recordsRead = ArgumentCaptor.forClass(Integer.class);
        verify(aggregator).record(eq(TP), bytesRead.capture(), recordsRead.capture());
        return new int[] {bytesRead.getValue(), recordsRead.getValue()};
    }

    private static <K, V> List<String> outcomes(CompletedFetch fetch, Deserializers<K, V> deserializers) {
        List<String> outcomes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            try {
                List<ConsumerRecord<K, V>> records = fetch.fetchRecords(CONFIG, deserializers, 2);
                if (records.isEmpty())
                    break;
                outcomes.add("records " + records.stream().map(ConsumerRecord::offset).collect(Collectors.toList())
                        + " next " + fetch.nextFetchOffset());
            } catch (RecordDeserializationException e) {
                outcomes.add("deserialization error at " + e.offset());
            } catch (KafkaException e) {
                outcomes.add(e.getClass().getSimpleName() + ": " + e.getMessage() + " / cause: "
                        + (e.getCause() == null ? null : e.getCause().getMessage()));
            } catch (RuntimeException | Error e) {
                outcomes.add(e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }
        return outcomes;
    }

    private static void predecodeOnOtherThread(CompletedFetch fetch, Deserializers<?, ?> deserializers) throws InterruptedException {
        join(start(() -> fetch.predecode(CONFIG, deserializers, BufferSupplier.create(), NO_LIMIT)));
    }

    private static Thread start(Runnable runnable) {
        Thread thread = new Thread(runnable);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void join(Thread thread) throws InterruptedException {
        thread.join(WAIT_MS);
        assertFalse(thread.isAlive());
    }

    /** Writes batches of {@link #RECORDS_PER_BATCH} records each, from offset 0, and flips the buffer. */
    private static void writeBatches(ByteBuffer buffer, Compression compression, int batches, IntFunction<byte[]> values) {
        ByteBuffer writable = buffer.duplicate();
        int offset = 0;
        for (int b = 0; b < batches; b++) {
            try (MemoryRecordsBuilder builder = MemoryRecords.builder(writable, compression, TimestampType.CREATE_TIME, offset)) {
                for (int i = 0; i < RECORDS_PER_BATCH; i++, offset++)
                    builder.append(offset, ("key-" + offset).getBytes(), values.apply(offset));
                builder.build();
            }
        }
        writable.flip();
        buffer.limit(writable.limit());
    }

    private static CompletedFetch newFetch(IntFunction<byte[]> values, int batches, Compression compression) {
        return newFetch(values, batches, compression, BufferSupplier.create());
    }

    /** A fetch whose application thread decompresses with the given supplier. */
    private static CompletedFetch newFetch(IntFunction<byte[]> values, int batches, Compression compression, BufferSupplier supplier) {
        ByteBuffer buffer = ByteBuffer.allocate(SIZE);
        writeBatches(buffer, compression, batches, values);
        return newFetch(buffer, mock(FetchMetricsAggregator.class), null, supplier);
    }

    /** Two batches without compression; the second one fails its CRC check. */
    private static CompletedFetch newCorruptFetch() {
        ByteBuffer buffer = ByteBuffer.allocate(SIZE);
        writeBatches(buffer, Compression.NONE, 2, i -> ("value-" + i).getBytes());
        // the last byte belongs to the last record of the second batch
        buffer.put(buffer.limit() - 1, (byte) (buffer.get(buffer.limit() - 1) + 1));
        return newFetch(buffer, mock(FetchMetricsAggregator.class), null);
    }

    /**
     * A fetch of the records in the buffer. If a lease is given, the fetch is the only part of the response, and
     * the creator of the lease is already done.
     */
    private static CompletedFetch newFetch(ByteBuffer buffer, FetchMetricsAggregator aggregator, ReceiveBufferPool.Lease lease) {
        return newFetch(buffer, aggregator, lease, BufferSupplier.create());
    }

    private static CompletedFetch newFetch(ByteBuffer buffer, FetchMetricsAggregator aggregator, ReceiveBufferPool.Lease lease,
                                    BufferSupplier supplier) {
        return newFetch(TP, buffer, aggregator, lease, supplier);
    }

    private static CompletedFetch newFetch(TopicPartition partition, ByteBuffer buffer, FetchMetricsAggregator aggregator,
                                    ReceiveBufferPool.Lease lease, BufferSupplier supplier) {
        MemoryRecords records = MemoryRecords.readableRecords(buffer.duplicate());
        LogContext logContext = new LogContext();
        ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.NONE);
        subscriptions.assignFromUser(Set.of(partition));
        CompletedFetch fetch = new CompletedFetch(
                logContext.logger(CompletedFetch.class),
                subscriptions,
                supplier,
                partition,
                new FetchResponseData.PartitionData().setPartitionIndex(partition.partition()).setRecords(records),
                aggregator,
                0L);
        if (lease != null) {
            fetch.receiveLease(lease, records.buffer());
            lease.release();
        }
        return fetch;
    }

    /**
     * Blocks the decoder thread when it asks for a buffer after it has given one back, that is when it starts to
     * decompress the second batch, until {@link #proceed} opens.
     */
    private static final class BlockingBufferSupplier extends BufferSupplier {
        private final BufferSupplier delegate = BufferSupplier.create();
        private final AtomicBoolean released = new AtomicBoolean();
        private final AtomicBoolean blocked = new AtomicBoolean();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch proceed = new CountDownLatch(1);

        @Override
        public ByteBuffer get(int capacity) {
            if (released.get() && blocked.compareAndSet(false, true)) {
                entered.countDown();
                try {
                    if (!proceed.await(WAIT_MS, TimeUnit.MILLISECONDS))
                        throw new IllegalStateException("the test did not let the decoder go on");
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            return delegate.get(capacity);
        }

        @Override
        public void release(ByteBuffer buffer) {
            released.set(true);
            delegate.release(buffer);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /** The fetches of a response that has a little data of each of many partitions. */
    private final class ManySmallPartitions {
        final List<CompletedFetch> fetches = new ArrayList<>();

        ManySmallPartitions(int partitions) {
            ByteBuffer records = ByteBuffer.allocate(1024);
            writeBatches(records, Compression.NONE, 1, i -> "live".getBytes());
            FetchMetricsAggregator metrics = mock(FetchMetricsAggregator.class);
            for (int i = 0; i < partitions; i++)
                fetches.add(newFetch(new TopicPartition("topic", i), records, metrics, null, BufferSupplier.create()));
        }
    }

    /** A {@link FetchPredecoder} whose only thread is busy with another fetch until {@link #unblock()}. */
    private final class BlockedDecoder {
        final BlockingDeserializer values = new BlockingDeserializer();
        final Deserializers<byte[], byte[]> deserializers = new Deserializers<>(new ByteArrayDeserializer(), values, null);
        final FetchPredecoder<byte[], byte[]> predecoder = new FetchPredecoder<>(CONFIG, deserializers, 1, new DecodedBytesLimit(32 * 1024 * 1024));

        BlockedDecoder() throws InterruptedException {
            predecoder.submit(newFetch(i -> BlockingDeserializer.BLOCK.getBytes(), 1, Compression.NONE));
            assertTrue(values.blocked.await(WAIT_MS, TimeUnit.MILLISECONDS));
        }

        void unblock() {
            values.proceed.countDown();
        }

        /** Lets the decoder thread decode a new fetch with the given value, and waits until it has done so. */
        void decode(String value) throws InterruptedException {
            predecoder.submit(newFetch(i -> value.getBytes(), 1, Compression.NONE));
            TestUtils.waitForCondition(() -> values.decoded.contains(value), WAIT_MS, "the fetch should be decoded");
        }

        void close() {
            unblock();
            predecoder.close();
            deserializers.close();
        }
    }

    /** Deserializers for large values. They count the decoded bytes. */
    private static final class LargeValues {
        static final int VALUE_BYTES = 256 * 1024;
        final AtomicLong decodedBytes = new AtomicLong();
        final Deserializers<byte[], byte[]> deserializers =
                new Deserializers<>(new ByteArrayDeserializer(), this::deserialize, null);

        private byte[] deserialize(String topic, byte[] data) {
            decodedBytes.addAndGet(data.length);
            return data;
        }
    }

    /** A buffered fetch that a decoder thread is decoding. The decoder is stuck at offset 3 until {@link #unblock()}. */
    private final class RunningDecode implements AutoCloseable {
        final BlockingDeserializer values = new BlockingDeserializer();
        final Deserializers<byte[], byte[]> deserializers = new Deserializers<>(new ByteArrayDeserializer(), values, null);
        final FetchPredecoder<byte[], byte[]> predecoder = new FetchPredecoder<>(CONFIG, deserializers, 1, new DecodedBytesLimit(32 * 1024 * 1024));
        final FetchBuffer buffer = new FetchBuffer(new LogContext());
        final ByteBuffer response = pool.tryAllocate(SIZE);
        final ReceiveBufferPool.Lease lease = spy(new ReceiveBufferPool.Lease(pool));
        final CompletedFetch fetch;

        RunningDecode() throws InterruptedException {
            writeBatches(response, Compression.NONE, 2, i -> (i == 3 ? BlockingDeserializer.BLOCK : "value-" + i).getBytes());
            fetch = newFetch(response, mock(FetchMetricsAggregator.class), lease);
            buffer.setAddListener(predecoder::submit);
            buffer.add(fetch);
            assertTrue(values.blocked.await(WAIT_MS, TimeUnit.MILLISECONDS));
        }

        void unblock() {
            values.proceed.countDown();
        }

        @Override
        public void close() {
            unblock();
            predecoder.close();
            deserializers.close();
        }
    }

    /** A buffer that holds only a fetch of a partition that the application has paused. Nothing decodes it. */
    private final class PausedPartition {
        final FetchBuffer buffer = new FetchBuffer(new LogContext());

        PausedPartition() {
            buffer.add(newPausedFetch());
        }
    }

    private CompletedFetch newPausedFetch() {
        ByteBuffer records = ByteBuffer.allocate(SIZE);
        writeBatches(records, Compression.NONE, 1, i -> "paused".getBytes());
        return newFetch(PAUSED_TP, records, mock(FetchMetricsAggregator.class), null, BufferSupplier.create());
    }

    /** Counts how often the consumer looks into the buffer. */
    private static final class CountingCollector extends FetchCollector<byte[], byte[]> {
        final AtomicInteger collections = new AtomicInteger();

        CountingCollector(ConsumerSubscriptionState subscriptions, Deserializers<byte[], byte[]> deserializers) {
            super(new LogContext(), mock(ConsumerMetadata.class), subscriptions, CONFIG, deserializers,
                    mock(FetchMetricsManager.class), new MockTime());
        }

        @Override
        public Fetch<byte[], byte[]> collectFetch(FetchBuffer fetchBuffer) {
            collections.incrementAndGet();
            return super.collectFetch(fetchBuffer);
        }
    }

    /**
     * A consumer that reads the buffer of a {@link RunningDecode} or a {@link PausedPartition}. Its calls run on an
     * application thread.
     */
    private final class PollingConsumer implements AutoCloseable {
        final AsyncKafkaConsumer<byte[], byte[]> consumer;
        Thread application;
        private boolean closed;

        private final ConsumerSubscriptionState subscriptions = assignedAtOffsetZero();
        private final CountingCollector collector;

        PollingConsumer(RunningDecode decode) {
            this(decode.deserializers, decode.buffer, decode.predecoder);
        }

        PollingConsumer(PausedPartition paused) {
            this(bytes, paused.buffer, null);
            pause();
        }

        private PollingConsumer(Deserializers<byte[], byte[]> deserializers, FetchBuffer buffer,
                                FetchPredecoder<byte[], byte[]> predecoder) {
            collector = new CountingCollector(subscriptions, deserializers);
            ConsumerMetadata metadata = mock(ConsumerMetadata.class);
            Metrics metrics = new Metrics();
            consumer = new AsyncKafkaConsumer<>(new LogContext(), "client", deserializers, buffer,
                    predecoder, collector, mock(FetchMetricsManager.class),
                    mock(RebalanceCallbackMetricsManager.class), new ConsumerInterceptors<>(List.of(), metrics), Time.SYSTEM,
                    networkThread(buffer), new LinkedBlockingQueue<>(), mock(CompletableEventReaper.class),
                    mock(ConsumerRebalanceListenerInvoker.class), metrics, subscriptions, metadata, LONG_POLL.toMillis(), 30_000, 1_000,
                    null, false, new PositionsValidator(new LogContext(), Time.SYSTEM, subscriptions, metadata));
        }

        /** Completes each poll event at once. At close it drops the buffered fetches, as the network thread does. */
        private ApplicationEventHandler networkThread(FetchBuffer buffer) {
            ApplicationEventHandler networkThread = mock(ApplicationEventHandler.class);
            when(networkThread.maximumTimeToWait()).thenReturn(LONG_POLL.toMillis());
            doAnswer(invocation -> {
                AsyncPollEvent event = invocation.getArgument(0);
                event.markValidatePositionsComplete();
                event.completeSuccessfully();
                return null;
            }).when(networkThread).add(isA(AsyncPollEvent.class));
            doAnswer(invocation -> {
                buffer.close();
                return null;
            }).when(networkThread).close(any());
            return networkThread;
        }

        FutureTask<ConsumerRecords<byte[], byte[]>> poll(Duration timeout) {
            return call(() -> consumer.poll(timeout));
        }

        FutureTask<Void> startClose() {
            closed = true;
            return call(() -> {
                consumer.close(CloseOptions.timeout(LONG_POLL));
                return null;
            });
        }

        private <T> FutureTask<T> call(Callable<T> callable) {
            FutureTask<T> call = new FutureTask<>(callable);
            application = start(call);
            return call;
        }

        void awaitWaitingPoll() throws InterruptedException {
            TestUtils.waitForCondition(() -> application.getState() == Thread.State.TIMED_WAITING, WAIT_MS,
                    "poll() should wait");
        }

        /** Without a wait it looks into the buffer all the time. */
        void assertFewCollections() {
            assertTrue(collector.collections.get() < 10, "looked into the buffer " + collector.collections + " times");
        }

        private void pause() {
            subscriptions.assignFromUser(Set.of(TP, PAUSED_TP));
            subscriptions.seek(TP, 0);
            subscriptions.seek(PAUSED_TP, 0);
            subscriptions.pause(PAUSED_TP);
        }

        void pauseWithDataInFront(FetchBuffer buffer) {
            pause();
            buffer.putBack(List.of(newPausedFetch()));
        }

        @Override
        public void close() {
            if (!closed)
                consumer.close(CloseOptions.timeout(Duration.ZERO));
        }
    }

    /** Keeps the values it decoded. It waits for {@link #proceed} before it returns the value {@link #BLOCK}. */
    private static final class BlockingDeserializer implements Deserializer<byte[]> {
        static final String BLOCK = "block";
        final Set<String> decoded = ConcurrentHashMap.newKeySet();
        final AtomicInteger calls = new AtomicInteger();
        final CountDownLatch blocked = new CountDownLatch(1);
        final CountDownLatch proceed = new CountDownLatch(1);

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            String value = new String(data);
            if (value.equals(BLOCK)) {
                blocked.countDown();
                awaitUninterruptibly(proceed);
            }
            decoded.add(value);
            calls.incrementAndGet();
            return data;
        }

        /** An interrupt does not end the wait, as it does not end the decompression of a batch. */
        private static void awaitUninterruptibly(CountDownLatch latch) {
            boolean interrupted = false;
            while (latch.getCount() > 0) {
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    /** Records the threads it runs on, and counts its calls down. */
    private static final class ThreadRecordingDeserializer implements Deserializer<byte[]> {
        final Set<String> threads = ConcurrentHashMap.newKeySet();
        final CountDownLatch calls;

        ThreadRecordingDeserializer(int calls) {
            this.calls = new CountDownLatch(calls);
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            threads.add(Thread.currentThread().getName());
            calls.countDown();
            return data;
        }
    }

    private static final class TestError extends Error {
        TestError(String message) {
            super(message);
        }
    }

    /** Throws a {@link TestError} for the value "boom". */
    private static final class ErrorDeserializer implements Deserializer<byte[]> {
        volatile boolean repaired;

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            if (!repaired && Arrays.equals(data, "boom".getBytes()))
                throw new TestError("boom");
            return data;
        }
    }

    /** A consumer with a fetch of five records. Record 3 raises an Error. */
    private static final class FailingFetch implements AutoCloseable {
        final CompletedFetch fetch;
        final FetchBuffer buffer = new FetchBuffer(new LogContext());

        final ErrorDeserializer deserializer = new ErrorDeserializer();

        private final Deserializers<byte[], byte[]> deserializers =
                new Deserializers<>(new ByteArrayDeserializer(), deserializer, null);
        private final ConsumerSubscriptionState subscriptions = assignedAtOffsetZero();
        private final FetchCollector<byte[], byte[]> collector;

        private FailingFetch(int maxPollRecords, DecodedBytesLimit limit) throws InterruptedException {
            fetch = newFetch(BOOM_AT_THREE, 1, Compression.lz4().build());
            collector = new FetchCollector<>(new LogContext(), mock(ConsumerMetadata.class), subscriptions,
                    configWithMaxPollRecords(maxPollRecords), deserializers, mock(FetchMetricsManager.class), new MockTime());
            buffer.add(fetch);
            join(start(() -> fetch.predecode(CONFIG, deserializers, BufferSupplier.create(), limit)));
        }

        /** The decoder thread reaches the record. */
        static FailingFetch foundByDecoder(int maxPollRecords) throws InterruptedException {
            return new FailingFetch(maxPollRecords, NO_LIMIT);
        }

        /** The decoder thread has room for the records before it only. */
        static FailingFetch foundByApplicationThread(int maxPollRecords) throws InterruptedException {
            FailingFetch failing = new FailingFetch(maxPollRecords, roomForThreeRecords());
            assertEquals(1, failing.stoppedByLimit());
            return failing;
        }

        private long stoppedByLimit() {
            return buffer.stats().decodedLimitCount.get();
        }

        List<Long> poll() {
            return offsets(collector.collectFetch(buffer).records().getOrDefault(TP, List.of()));
        }

        long position() {
            return subscriptions.position(TP).offset;
        }

        @Override
        public void close() {
            buffer.close();
            deserializers.close();
        }
    }

    /**
     * Fails the first time a buffer is given back after the second decompression has started, that is when the
     * second batch is done. LZ4 gives buffers back when its stream is closed, outside the code that wraps errors
     * into a KafkaException, so the exception reaches CompletedFetch as it is.
     */
    private static final class FailingReleaseBufferSupplier extends BufferSupplier {
        private final BufferSupplier delegate = BufferSupplier.create();
        private boolean released;
        private boolean secondStream;
        volatile IllegalStateException thrown;

        @Override
        public ByteBuffer get(int capacity) {
            if (released)
                secondStream = true;
            return delegate.get(capacity);
        }

        @Override
        public void release(ByteBuffer buffer) {
            released = true;
            if (secondStream && thrown == null) {
                thrown = new IllegalStateException("release failed");
                throw thrown;
            }
            delegate.release(buffer);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
