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
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.ControlRecordType;
import org.apache.kafka.common.record.internal.DefaultRecord;
import org.apache.kafka.common.record.internal.EndTransactionMarker;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.record.internal.Records;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteBufferDeserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.UUIDDeserializer;
import org.apache.kafka.common.serialization.UUIDSerializer;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedConstruction;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockConstruction;

public class CompletedFetchTest {

    private static final String TOPIC_NAME = "test";
    private static final TopicPartition TP = new TopicPartition(TOPIC_NAME, 0);
    private static final long PRODUCER_ID = 1000L;
    private static final short PRODUCER_EPOCH = 0;

    @Test
    public void testSimple() {
        long fetchOffset = 5;
        int startingOffset = 10;
        int numRecords = 11;        // Records for 10-20
        FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
                .setRecords(newRecords(startingOffset, numRecords, fetchOffset));

        Deserializers<String, String> deserializers = newStringDeserializers();
        FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);

        CompletedFetch completedFetch = newCompletedFetch(fetchOffset, partitionData);

        List<ConsumerRecord<String, String>> records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
        assertEquals(10, records.size());
        ConsumerRecord<String, String> record = records.get(0);
        assertEquals(10, record.offset());

        records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
        assertEquals(1, records.size());
        record = records.get(0);
        assertEquals(20, record.offset());

        records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
        assertEquals(0, records.size());
    }

    @Test
    public void testAbortedTransactionRecordsRemoved() {
        int numRecords = 10;
        Records rawRecords = newTransactionalRecords(ControlRecordType.ABORT, numRecords);

        FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
                .setRecords(rawRecords)
                .setAbortedTransactions(newAbortedTransactions());

        try (final Deserializers<String, String> deserializers = newStringDeserializers()) {
            FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_COMMITTED, true);
            CompletedFetch completedFetch = newCompletedFetch(0, partitionData);
            List<ConsumerRecord<String, String>> records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
            assertEquals(0, records.size());

            fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);
            completedFetch = newCompletedFetch(0, partitionData);
            records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
            assertEquals(numRecords, records.size());
        }
    }

    @Test
    public void testCommittedTransactionRecordsIncluded() {
        int numRecords = 10;
        Records rawRecords = newTransactionalRecords(ControlRecordType.COMMIT, numRecords);
        FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
                .setRecords(rawRecords);
        CompletedFetch completedFetch = newCompletedFetch(0, partitionData);
        try (final Deserializers<String, String> deserializers = newStringDeserializers()) {
            FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_COMMITTED, true);
            List<ConsumerRecord<String, String>> records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
            assertEquals(10, records.size());
        }
    }

    @Test
    public void testNegativeFetchCount() {
        long fetchOffset = 0;
        int startingOffset = 0;
        int numRecords = 10;
        FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
                .setRecords(newRecords(startingOffset, numRecords, fetchOffset));

        try (final Deserializers<String, String> deserializers = newStringDeserializers()) {
            CompletedFetch completedFetch = newCompletedFetch(fetchOffset, partitionData);
            FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);

            List<ConsumerRecord<String, String>> records = completedFetch.fetchRecords(fetchConfig, deserializers, -10);
            assertEquals(0, records.size());
        }
    }

    @Test
    public void testPrefetchOffsetAndEligibility() {
        // Records for 10-20: a prefetch continues at offset 21
        Records records = newRecords(10, 11, 5);
        CompletedFetch withRecords = newCompletedFetch(5, new FetchResponseData.PartitionData().setRecords(records));
        assertEquals(21, withRecords.prefetchOffset);
        assertEquals(records.sizeInBytes(), withRecords.sizeInBytes);
        assertTrue(withRecords.prefetchEligible);

        // No fetch may continue after a response that has no records or that has an error
        CompletedFetch withoutRecords = newCompletedFetch(5, new FetchResponseData.PartitionData());
        assertEquals(5, withoutRecords.prefetchOffset);
        assertFalse(withoutRecords.prefetchEligible);

        CompletedFetch withError = newCompletedFetch(5, new FetchResponseData.PartitionData()
                .setRecords(records)
                .setErrorCode(Errors.OFFSET_OUT_OF_RANGE.code()));
        assertFalse(withError.prefetchEligible);
    }

    @Test
    public void testNoRecordsInFetch() {
        FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
                .setPartitionIndex(0)
                .setHighWatermark(10)
                .setLastStableOffset(20)
                .setLogStartOffset(0);

        CompletedFetch completedFetch = newCompletedFetch(1, partitionData);
        try (final Deserializers<String, String> deserializers = newStringDeserializers()) {
            FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);
            List<ConsumerRecord<String, String>> records = completedFetch.fetchRecords(fetchConfig, deserializers, 10);
            assertEquals(0, records.size());
        }
    }

    @Test
    public void testCorruptedMessage() {
        // Create one good record and then one "corrupted" record.
        try (final MemoryRecordsBuilder builder = MemoryRecords.builder(ByteBuffer.allocate(1024), Compression.NONE, TimestampType.CREATE_TIME, 0);
             final UUIDSerializer serializer = new UUIDSerializer()) {
            builder.append(new SimpleRecord(serializer.serialize(TOPIC_NAME, UUID.randomUUID())));
            builder.append(0L, "key".getBytes(), "value".getBytes());
            builder.append(new SimpleRecord(serializer.serialize(TOPIC_NAME, UUID.randomUUID())));
            Headers headers = new RecordHeaders();
            headers.add("hkey", "hvalue".getBytes());
            builder.append(10L, serializer.serialize("key", UUID.randomUUID()), "otherValue".getBytes(), headers.toArray());
            Records records = builder.build();

            FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
                    .setPartitionIndex(0)
                    .setHighWatermark(10)
                    .setLastStableOffset(20)
                    .setLogStartOffset(0)
                    .setRecords(records);

            try (final Deserializers<UUID, UUID> deserializers = newUuidDeserializers()) {
                FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_COMMITTED, false);
                CompletedFetch completedFetch = newCompletedFetch(0, partitionData);

                completedFetch.fetchRecords(fetchConfig, deserializers, 10);

                RecordDeserializationException thrown = assertThrows(RecordDeserializationException.class,
                        () -> completedFetch.fetchRecords(fetchConfig, deserializers, 10));
                assertEquals(RecordDeserializationException.DeserializationExceptionOrigin.KEY, thrown.origin());
                assertEquals(1, thrown.offset());
                assertEquals(TOPIC_NAME, thrown.topicPartition().topic());
                assertEquals(0, thrown.topicPartition().partition());
                assertEquals(0, thrown.timestamp());
                assertArrayEquals("key".getBytes(), Utils.toNullableArray(thrown.keyBuffer()));
                assertArrayEquals("value".getBytes(), Utils.toNullableArray(thrown.valueBuffer()));
                assertEquals(0, thrown.headers().toArray().length);

                CompletedFetch completedFetch2 = newCompletedFetch(2, partitionData);
                completedFetch2.fetchRecords(fetchConfig, deserializers, 10);
                RecordDeserializationException valueThrown = assertThrows(RecordDeserializationException.class,
                        () -> completedFetch2.fetchRecords(fetchConfig, deserializers, 10));
                assertEquals(RecordDeserializationException.DeserializationExceptionOrigin.VALUE, valueThrown.origin());
                assertEquals(3, valueThrown.offset());
                assertEquals(TOPIC_NAME, valueThrown.topicPartition().topic());
                assertEquals(0, valueThrown.topicPartition().partition());
                assertEquals(10L, valueThrown.timestamp());
                assertNotNull(valueThrown.keyBuffer());
                assertArrayEquals("otherValue".getBytes(), Utils.toNullableArray(valueThrown.valueBuffer()));
                assertEquals(headers, valueThrown.headers());
            }
        }
    }

    /**
     * Records of magic v2 batches are read straight from the batch bytes, without a DefaultRecord for each record.
     */
    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testFetchRecordsDoesNotCreateDefaultRecords(CompressionType compressionType) {
        FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);
        CompletedFetch completedFetch = newCompletedFetch(0, new FetchResponseData.PartitionData()
                .setRecords(newBatches(compressionType, 0, 2, 5, true)));

        try (Deserializers<byte[], byte[]> deserializers = newByteArrayDeserializers();
             MockedConstruction<DefaultRecord> defaultRecords = mockConstruction(DefaultRecord.class)) {
            List<ConsumerRecord<byte[], byte[]>> records = completedFetch.fetchRecords(fetchConfig, deserializers, 100);
            assertEquals(0, defaultRecords.constructed().size());
            assertBatchRecords(records, 0, 10, true);
        }
    }

    /**
     * Records that were already returned keep their key, value and headers while the next batches are read.
     */
    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = {"NONE", "LZ4"})
    public void testRecordsKeepTheirBytesWhenTheNextBatchIsRead(CompressionType compressionType) {
        for (boolean withHeaders : new boolean[] {false, true}) {
            FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);
            CompletedFetch completedFetch = newCompletedFetch(0, new FetchResponseData.PartitionData()
                    .setRecords(newBatches(compressionType, 0, 4, 5, withHeaders)));

            try (Deserializers<byte[], byte[]> deserializers = newByteArrayDeserializers()) {
                List<ConsumerRecord<byte[], byte[]>> all = new ArrayList<>();
                // 3 records a call: a call ends in the middle of a batch and the next one crosses into a new batch
                for (int i = 0; i < 7; i++)
                    all.addAll(completedFetch.fetchRecords(fetchConfig, deserializers, 3));
                assertBatchRecords(all, 0, 20, withHeaders);
            }
        }
    }

    /**
     * A deserializer that is not known to copy its input, such as ByteBufferDeserializer, reads each record from
     * its own buffer, so the values handed out do not change when the next batch is read.
     */
    @Test
    public void testValuesOfOtherDeserializersKeepTheirBytesWhenTheNextBatchIsRead() {
        FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);
        CompletedFetch completedFetch = newCompletedFetch(0, new FetchResponseData.PartitionData()
                .setRecords(newBatches(CompressionType.LZ4, 0, 2, 5, false)));

        try (Deserializers<ByteBuffer, ByteBuffer> deserializers =
                     new Deserializers<>(new ByteBufferDeserializer(), new ByteBufferDeserializer(), null)) {
            List<ConsumerRecord<ByteBuffer, ByteBuffer>> first = completedFetch.fetchRecords(fetchConfig, deserializers, 5);
            List<ConsumerRecord<ByteBuffer, ByteBuffer>> second = completedFetch.fetchRecords(fetchConfig, deserializers, 5);
            assertEquals(5, first.size());
            assertEquals(5, second.size());
            for (int i = 0; i < 5; i++) {
                assertEquals(ByteBuffer.wrap(("value-" + i).getBytes()), first.get(i).value());
                assertEquals(ByteBuffer.wrap(("value-" + (i + 5)).getBytes()), second.get(i).value());
            }
        }
    }

    /**
     * The key and value kept in a RecordDeserializationException are copies, so they do not change when the
     * same reused Record reads other records.
     */
    @Test
    public void testDeserializationExceptionKeepsCopiesOfKeyAndValue() {
        FetchConfig fetchConfig = newFetchConfig(IsolationLevel.READ_UNCOMMITTED, true);
        ByteBuffer buffer = ByteBuffer.allocate(8192);
        try (MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, Compression.lz4().build(), TimestampType.CREATE_TIME, 0)) {
            builder.append(0L, "key-0".getBytes(), new byte[] {0, 0, 0, 1});
            // IntegerDeserializer fails: the value is not 4 bytes long
            builder.append(1L, "key-1".getBytes(), "bad".getBytes());
            builder.build();
        }
        try (MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, Compression.lz4().build(), TimestampType.CREATE_TIME, 2)) {
            builder.append(2L, "key-2".getBytes(), new byte[] {0, 0, 0, 3});
            builder.build();
        }
        buffer.flip();
        CompletedFetch completedFetch = newCompletedFetch(0, new FetchResponseData.PartitionData()
                .setRecords(MemoryRecords.readableRecords(buffer)));

        try (Deserializers<byte[], Integer> deserializers =
                     new Deserializers<>(new ByteArrayDeserializer(), new IntegerDeserializer(), null)) {
            assertEquals(1, completedFetch.fetchRecords(fetchConfig, deserializers, 10).size());
            RecordDeserializationException thrown = assertThrows(RecordDeserializationException.class,
                    () -> completedFetch.fetchRecords(fetchConfig, deserializers, 10));
            assertEquals(1, thrown.offset());
            ByteBuffer key = thrown.keyBuffer();
            ByteBuffer value = thrown.valueBuffer();
            assertNotSame(key, value);

            // try the failed record again, as the application does if it does not seek past it
            assertThrows(RecordDeserializationException.class, () -> completedFetch.fetchRecords(fetchConfig, deserializers, 10));

            assertSame(key, thrown.keyBuffer());
            assertEquals(ByteBuffer.wrap("key-1".getBytes()), key);
            assertEquals(ByteBuffer.wrap("bad".getBytes()), value);
            // a copy holds only its own bytes
            assertEquals(key.remaining(), key.capacity());
            assertEquals(value.remaining(), value.capacity());
        }
    }

    private static void assertBatchRecords(List<ConsumerRecord<byte[], byte[]>> records,
                                           long baseOffset,
                                           int count,
                                           boolean withHeaders) {
        assertEquals(count, records.size());
        for (int i = 0; i < count; i++) {
            ConsumerRecord<byte[], byte[]> record = records.get(i);
            long offset = baseOffset + i;
            assertEquals(offset, record.offset());
            assertEquals(offset, record.timestamp());
            assertArrayEquals(("key-" + offset).getBytes(), record.key());
            assertArrayEquals(("value-" + offset).getBytes(), record.value());
            if (withHeaders)
                assertArrayEquals(("header-" + offset).getBytes(), record.headers().lastHeader("h").value());
            else
                assertEquals(0, record.headers().toArray().length);
        }
    }

    private Records newBatches(CompressionType compressionType, long baseOffset, int batches, int recordsPerBatch, boolean withHeaders) {
        ByteBuffer buffer = ByteBuffer.allocate(8192);
        long offset = baseOffset;
        for (int b = 0; b < batches; b++) {
            try (MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, Compression.of(compressionType).build(),
                    TimestampType.CREATE_TIME, offset)) {
                for (int i = 0; i < recordsPerBatch; i++, offset++) {
                    Header[] headers = withHeaders
                            ? new Header[] {new RecordHeader("h", ("header-" + offset).getBytes())}
                            : new Header[0];
                    builder.append(offset, ("key-" + offset).getBytes(), ("value-" + offset).getBytes(), headers);
                }
                builder.build();
            }
        }
        buffer.flip();
        return MemoryRecords.readableRecords(buffer);
    }

    private CompletedFetch newCompletedFetch(long fetchOffset,
                                             FetchResponseData.PartitionData partitionData) {
        LogContext logContext = new LogContext();
        ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.NONE);
        FetchMetricsRegistry metricsRegistry = new FetchMetricsRegistry();
        FetchMetricsManager metrics = new FetchMetricsManager(new Metrics(), metricsRegistry);
        FetchMetricsAggregator metricAggregator = new FetchMetricsAggregator(metrics, Collections.singleton(TP));

        return new CompletedFetch(
                logContext.logger(CompletedFetch.class),
                subscriptions,
                BufferSupplier.create(),
                TP,
                partitionData,
                metricAggregator,
                fetchOffset);
    }

    private static Deserializers<UUID, UUID> newUuidDeserializers() {
        return new Deserializers<>(new UUIDDeserializer(), new UUIDDeserializer(), null);
    }

    private static Deserializers<byte[], byte[]> newByteArrayDeserializers() {
        return new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);
    }

    private static Deserializers<String, String> newStringDeserializers() {
        return new Deserializers<>(new StringDeserializer(), new StringDeserializer(), null);
    }

    private static FetchConfig newFetchConfig(IsolationLevel isolationLevel, boolean checkCrcs) {
        return new FetchConfig(
                ConsumerConfig.DEFAULT_FETCH_MIN_BYTES,
                ConsumerConfig.DEFAULT_FETCH_MAX_BYTES,
                ConsumerConfig.DEFAULT_FETCH_MAX_WAIT_MS,
                ConsumerConfig.DEFAULT_MAX_PARTITION_FETCH_BYTES,
                ConsumerConfig.DEFAULT_MAX_POLL_RECORDS,
                checkCrcs,
                ConsumerConfig.DEFAULT_CLIENT_RACK,
                isolationLevel
        );
    }

    private Records newRecords(long baseOffset, int count, long firstMessageId) {
        try (final MemoryRecordsBuilder builder = MemoryRecords.builder(ByteBuffer.allocate(1024), Compression.NONE, TimestampType.CREATE_TIME, baseOffset)) {
            for (int i = 0; i < count; i++)
                builder.append(0L, "key".getBytes(), ("value-" + (firstMessageId + i)).getBytes());
            return builder.build();
        }
    }

    private Records newTransactionalRecords(ControlRecordType controlRecordType, int numRecords) {
        Time time = new MockTime();
        ByteBuffer buffer = ByteBuffer.allocate(1024);

        try (MemoryRecordsBuilder builder = MemoryRecords.builder(buffer,
                RecordBatch.CURRENT_MAGIC_VALUE,
                Compression.NONE,
                TimestampType.CREATE_TIME,
                0,
                time.milliseconds(),
                PRODUCER_ID,
                PRODUCER_EPOCH,
                0,
                true,
                RecordBatch.NO_PARTITION_LEADER_EPOCH)) {
            for (int i = 0; i < numRecords; i++)
                builder.append(new SimpleRecord(time.milliseconds(), "key".getBytes(), "value".getBytes()));

            builder.build();
        }

        writeTransactionMarker(buffer, controlRecordType, numRecords, time);
        buffer.flip();

        return MemoryRecords.readableRecords(buffer);
    }

    private void writeTransactionMarker(ByteBuffer buffer,
                                        ControlRecordType controlRecordType,
                                        int offset,
                                        Time time) {
        MemoryRecords.writeEndTransactionalMarker(buffer,
                offset,
                time.milliseconds(),
                0,
                PRODUCER_ID,
                PRODUCER_EPOCH,
                new EndTransactionMarker(controlRecordType, 0));
    }

    private List<FetchResponseData.AbortedTransaction> newAbortedTransactions() {
        FetchResponseData.AbortedTransaction abortedTransaction = new FetchResponseData.AbortedTransaction();
        abortedTransaction.setFirstOffset(0);
        abortedTransaction.setProducerId(PRODUCER_ID);
        return Collections.singletonList(abortedTransaction);
    }
}
