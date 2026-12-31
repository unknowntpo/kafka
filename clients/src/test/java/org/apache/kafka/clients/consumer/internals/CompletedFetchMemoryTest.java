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

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.EndTransactionMarker;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/** A {@link CompletedFetch} does not keep more memory than it needs, and no record is lost or returned twice for that. */
public class CompletedFetchMemoryTest {

    private static final TopicPartition TP = new TopicPartition("topic", 0);
    private static final int SIZE = 512 * 1024;
    private static final List<Long> ALL_OFFSETS = List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
    private static final FetchConfig CONFIG = new FetchConfig(1, SIZE, 0, SIZE, 500, true, "", IsolationLevel.READ_UNCOMMITTED);

    private final Deserializers<byte[], byte[]> bytes =
            new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);

    /**
     * The partition is paused after the application has taken some of the decoded records. The others give up their
     * room, and after a resume the application gets the same records.
     */
    @ParameterizedTest
    @ValueSource(ints = {0, 3, 5, 7})
    public void testPausedFetchGivesUpItsDecodedRecords(int taken) throws Exception {
        DecodedBytesLimit limit = new DecodedBytesLimit(1024 * 1024);
        FetchBuffer buffer = new FetchBuffer(new LogContext());
        FetchMetricsAggregator metrics = mock(FetchMetricsAggregator.class);
        CompletedFetch fetch = newFetch(twoBatches(i -> ("value-" + i).getBytes()), List.of(), metrics);
        buffer.add(fetch);
        predecodeOnOtherThread(fetch, CONFIG, limit);
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        if (taken > 0)
            records.addAll(fetch.fetchRecords(CONFIG, bytes, taken));

        fetch.setAside(false);
        assertTrue(limit.reserved() > 0, "the records stay while there is room");
        fetch.setAside(true);
        fetch.setAside(true);
        assertEquals(0, limit.reserved());
        assertEquals(fetch.sizeInBytes, buffer.stats().undeliveredBytes.get());
        assertEquals(1, buffer.stats().pausedUndecodeCount.get());

        while (!fetch.isExhausted())
            records.addAll(fetch.fetchRecords(CONFIG, bytes, 2));
        assertEquals(ALL_OFFSETS, offsets(records));
        for (int i = 0; i < records.size(); i++)
            assertArrayEquals(("value-" + i).getBytes(), records.get(i).value());
        fetch.drain();
        verify(metrics).record(eq(TP), anyInt(), eq(10));
    }

    /** The first batch was aborted. Its records do not come back after the decode starts again behind it. */
    @Test
    public void testDecodeStartsAgainBehindAnAbortedTransaction() throws Exception {
        long abortedProducer = 1;
        long otherProducer = 2;
        ByteBuffer data = ByteBuffer.allocate(SIZE);
        SimpleRecord[] three = {new SimpleRecord("a".getBytes()), new SimpleRecord("b".getBytes()), new SimpleRecord("c".getBytes())};
        data.put(MemoryRecords.withRecords(0, Compression.NONE, three).buffer());
        data.put(MemoryRecords.withTransactionalRecords(3, Compression.NONE, abortedProducer, (short) 0, 0, 0, three).buffer());
        data.put(MemoryRecords.withTransactionalRecords(6, Compression.NONE, otherProducer, (short) 0, 0, 0, three).buffer());
        data.put(MemoryRecords.withEndTransactionMarker(9, 0, 0, abortedProducer, (short) 0,
                new EndTransactionMarker(ControlRecordType.ABORT, 0)).buffer());
        data.put(MemoryRecords.withTransactionalRecords(10, Compression.NONE, abortedProducer, (short) 0, 3, 0, three).buffer());
        data.flip();
        CompletedFetch committed = newFetch(data, List.of(new FetchResponseData.AbortedTransaction().setProducerId(abortedProducer)
                .setFirstOffset(3)), mock(FetchMetricsAggregator.class));
        FetchConfig config = new FetchConfig(1, SIZE, 0, SIZE, 500, true, "", IsolationLevel.READ_COMMITTED);
        predecodeOnOtherThread(committed, config, new DecodedBytesLimit(0));

        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>(committed.fetchRecords(config, bytes, 4));
        committed.setAside(true);
        while (!committed.isExhausted())
            records.addAll(committed.fetchRecords(config, bytes, 1));
        assertEquals(List.of(0L, 1L, 2L, 6L, 7L, 8L, 10L, 11L, 12L), offsets(records));
        assertEquals(13, committed.nextFetchOffset());
    }

    /** The application thread is inside a batch when the partition is paused. It goes on at the same record later. */
    @Test
    public void testPausedFetchIsReadOnInsideABatch() {
        CompletedFetch fetch = newFetch(twoBatches(i -> ("value-" + i).getBytes()), List.of(), mock(FetchMetricsAggregator.class));
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        while (!fetch.isExhausted()) {
            records.addAll(fetch.fetchRecords(CONFIG, bytes, 3));
            fetch.setAside(true);
            fetch.setAside(true);
        }
        assertEquals(ALL_OFFSETS, offsets(records));
    }

    /** A small batch that is very large when it is decompressed is not decompressed as a whole. */
    @Test
    public void testBatchWithAHighCompressionRatio() throws Exception {
        int valueBytes = CompletedFetch.MAX_DECOMPRESSION_ARRAY_BYTES / 2;
        CompletedFetch fetch = newFetch(twoBatches(i -> new byte[valueBytes]), List.of(), mock(FetchMetricsAggregator.class));
        assertTrue(fetch.sizeInBytes < valueBytes);
        predecodeOnOtherThread(fetch, CONFIG, new DecodedBytesLimit(0));
        List<ConsumerRecord<byte[], byte[]>> records = fetch.fetchRecords(CONFIG, bytes, 100);
        assertEquals(ALL_OFFSETS, offsets(records));
        records.forEach(record -> assertArrayEquals(new byte[valueBytes], record.value()));
    }

    /**
     * A record that is much larger than the others is decompressed into a large array. A small record with a header, whose
     * header points into the array of its batch, does not keep that array.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHeaderDoesNotKeepTheArrayOfALargeRecord(boolean sameBatch) throws Exception {
        SimpleRecord large = new SimpleRecord(new byte[5 * CompletedFetch.MAX_DECOMPRESSION_ARRAY_BYTES]);
        SimpleRecord small = withHeader(new byte[100]);
        ByteBuffer data = ByteBuffer.allocate(SIZE);
        if (sameBatch) {
            data.put(MemoryRecords.withRecords(0, Compression.lz4().build(), large, small, small).buffer());
        } else {
            data.put(MemoryRecords.withRecords(0, Compression.lz4().build(), large).buffer());
            data.put(MemoryRecords.withRecords(1, Compression.lz4().build(), small, small).buffer());
        }
        data.flip();
        CompletedFetch fetch = newFetch(data, List.of(), mock(FetchMetricsAggregator.class));
        predecodeOnOtherThread(fetch, CONFIG, new DecodedBytesLimit(0));
        List<ConsumerRecord<byte[], byte[]>> records = fetch.fetchRecords(CONFIG, bytes, 100);
        assertEquals(List.of(0L, 1L, 2L), offsets(records));
        for (byte[] array : headerArrays(records))
            assertTrue(array.length <= CompletedFetch.MAX_DECOMPRESSION_ARRAY_BYTES, "a header keeps " + array.length + " bytes");
        assertArrayEquals("trace".getBytes(), records.get(2).headers().lastHeader("id").value());
    }

    /**
     * The headers of the decoded records keep the arrays that the batches were decompressed into. These arrays count, also
     * if only one record has a header, or if the batch does not compress and its array is much larger than its records.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 50})
    public void testArraysThatHeadersKeepCount(int recordsForEachHeader) throws Exception {
        Random random = new Random(1);
        SimpleRecord[] batch = new SimpleRecord[50];
        long valueBytes = 0;
        for (int i = 0; i < batch.length; i++) {
            byte[] value = new byte[1000];
            random.nextBytes(value);
            batch[i] = i % recordsForEachHeader == 0 ? withHeader(value) : new SimpleRecord(value);
            valueBytes += value.length;
        }
        CompletedFetch fetch = newFetch(MemoryRecords.withRecords(0, Compression.lz4().build(), batch).buffer(), List.of(),
                mock(FetchMetricsAggregator.class));
        DecodedBytesLimit limit = new DecodedBytesLimit(0);
        predecodeOnOtherThread(fetch, CONFIG, limit);
        long counted = limit.reserved();
        long kept = valueBytes;
        for (byte[] array : headerArrays(fetch.fetchRecords(CONFIG, bytes, 100)))
            kept += array.length;
        assertTrue(counted >= kept, "counted " + counted + " bytes, but the records keep " + kept);
        assertEquals(0, limit.reserved());
    }

    /** One record has a header. Only the poll that takes this record gives back the room of the header. */
    @Test
    public void testRoomOfAHeaderIsGivenBackWithItsRecord() throws Exception {
        SimpleRecord[] batch = new SimpleRecord[100];
        for (int i = 0; i < batch.length; i++)
            batch[i] = i == 85 ? withHeader(new byte[1000]) : new SimpleRecord(new byte[1000]);
        CompletedFetch fetch = newFetch(MemoryRecords.withRecords(0, Compression.NONE, batch).buffer(), List.of(),
                mock(FetchMetricsAggregator.class));
        DecodedBytesLimit limit = new DecodedBytesLimit(0);
        predecodeOnOtherThread(fetch, CONFIG, limit);

        for (int first = 0; first < batch.length; first += 10) {
            long before = limit.reserved();
            assertEquals(10, fetch.fetchRecords(CONFIG, bytes, 10).size());
            long expected = 10 * (1000 + CompletedFetch.RECORD_OVERHEAD_BYTES) + (first == 80 ? CompletedFetch.HEADER_OVERHEAD_BYTES : 0);
            // each record also has a few bytes for its fields
            assertEquals(expected, before - limit.reserved(), 120, "from record " + first);
        }
        assertEquals(0, limit.reserved());
    }

    private static SimpleRecord withHeader(byte[] value) {
        return new SimpleRecord(0, null, value, new Header[]{new RecordHeader("id", "trace".getBytes())});
    }

    /** The arrays that the headers point into, each one once. */
    private static Set<byte[]> headerArrays(List<ConsumerRecord<byte[], byte[]>> records) throws Exception {
        Set<byte[]> arrays = Collections.newSetFromMap(new IdentityHashMap<>());
        for (ConsumerRecord<byte[], byte[]> record : records)
            for (Header header : record.headers())
                arrays.add(((ByteBuffer) TestUtils.fieldValue(header, RecordHeader.class, "valueBuffer")).array());
        assertFalse(arrays.isEmpty());
        return arrays;
    }

    private static List<Long> offsets(List<ConsumerRecord<byte[], byte[]>> records) {
        return records.stream().map(ConsumerRecord::offset).collect(Collectors.toList());
    }

    private void predecodeOnOtherThread(CompletedFetch fetch, FetchConfig config, DecodedBytesLimit limit) throws InterruptedException {
        Thread thread = new Thread(() -> fetch.predecode(config, bytes, BufferSupplier.create(), limit));
        thread.start();
        thread.join(30_000);
        assertFalse(thread.isAlive());
    }

    /** Two LZ4 batches of five records each. */
    private static ByteBuffer twoBatches(IntFunction<byte[]> values) {
        ByteBuffer data = ByteBuffer.allocate(SIZE);
        for (int first = 0; first < 10; first += 5) {
            SimpleRecord[] records = new SimpleRecord[5];
            for (int i = 0; i < 5; i++)
                records[i] = new SimpleRecord(values.apply(first + i));
            data.put(MemoryRecords.withRecords(first, Compression.lz4().build(), records).buffer());
        }
        data.flip();
        return data;
    }

    private static CompletedFetch newFetch(ByteBuffer data, List<FetchResponseData.AbortedTransaction> aborted,
                                           FetchMetricsAggregator metrics) {
        LogContext logContext = new LogContext();
        ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.NONE);
        subscriptions.assignFromUser(Set.of(TP));
        return new CompletedFetch(logContext.logger(CompletedFetch.class), subscriptions, BufferSupplier.create(), TP,
                new FetchResponseData.PartitionData().setRecords(MemoryRecords.readableRecords(data)).setAbortedTransactions(aborted),
                metrics, 0L);
    }
}
