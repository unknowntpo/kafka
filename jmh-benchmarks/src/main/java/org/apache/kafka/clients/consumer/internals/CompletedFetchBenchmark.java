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
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;
import org.apache.kafka.common.record.internal.RecordBatch;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.slf4j.Logger;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Measures the time {@link CompletedFetch#fetchRecords} needs per record to turn the records of one
 * fetched partition into {@link ConsumerRecord}s.
 *
 * <p>This class is in the package of {@link CompletedFetch} because the constructor,
 * {@code fetchRecords} and {@code drain} are package-private.
 */
@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 5)
@Measurement(iterations = 10)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class CompletedFetchBenchmark {

    private static final int RECORD_COUNT = 1000;
    private static final int BATCH_BYTES = 16 * 1024;
    private static final TopicPartition TP = new TopicPartition("topic", 0);

    @Param(value = {"100", "1024"})
    private int recordSize;

    @Param(value = {"NONE", "LZ4"})
    private CompressionType compressionType;

    private ByteBuffer recordsBuffer;
    private Logger log;
    private Metrics metrics;
    private ConsumerSubscriptionState subscriptions;
    private FetchMetricsAggregator metricAggregator;
    private BufferSupplier decompressionBufferSupplier;
    private FetchConfig fetchConfig;
    private Deserializers<byte[], byte[]> deserializers;

    @Setup
    public void setup(Blackhole bh) {
        recordsBuffer = createRecords();

        LogContext logContext = new LogContext();
        log = logContext.logger(CompletedFetch.class);
        subscriptions = new ConsumerSubscriptionState(logContext, AutoOffsetResetStrategy.EARLIEST);
        subscriptions.assignFromUser(Set.of(TP));
        subscriptions.seek(TP, 0);
        metrics = new Metrics();
        metricAggregator = new FetchMetricsAggregator(
            new FetchMetricsManager(metrics, new FetchMetricsRegistry()), Set.of(TP));
        decompressionBufferSupplier = BufferSupplier.create();
        fetchConfig = new FetchConfig(
            ConsumerConfig.DEFAULT_FETCH_MIN_BYTES,
            ConsumerConfig.DEFAULT_FETCH_MAX_BYTES,
            ConsumerConfig.DEFAULT_FETCH_MAX_WAIT_MS,
            ConsumerConfig.DEFAULT_MAX_PARTITION_FETCH_BYTES,
            ConsumerConfig.DEFAULT_MAX_POLL_RECORDS,
            true,
            ConsumerConfig.DEFAULT_CLIENT_RACK,
            IsolationLevel.READ_UNCOMMITTED);
        deserializers = new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);

        // @OperationsPerInvocation divides the score by RECORD_COUNT.
        int count = fetchAllRecords(bh);
        if (count != RECORD_COUNT)
            throw new IllegalStateException("Expected " + RECORD_COUNT + " records but fetched " + count);
    }

    @TearDown
    public void tearDown() {
        deserializers.close();
        decompressionBufferSupplier.close();
        metrics.close();
    }

    private ByteBuffer createRecords() {
        Compression compression = Compression.of(compressionType).build();
        Random random = new Random(0);
        byte[] value = new byte[recordSize];
        int recordsPerBatch = BATCH_BYTES / recordSize;
        // Twice the uncompressed size, so that the builders never need to grow their buffer.
        ByteBuffer buffer = ByteBuffer.allocate(2 * (RECORD_COUNT * recordSize + BATCH_BYTES));
        long offset = 0;
        while (offset < RECORD_COUNT) {
            MemoryRecordsBuilder builder = MemoryRecords.builder(buffer, RecordBatch.CURRENT_MAGIC_VALUE,
                compression, TimestampType.CREATE_TIME, offset);
            for (int i = 0; i < recordsPerBatch && offset < RECORD_COUNT; i++, offset++) {
                // Upper-case letters, like the payload of kafka-producer-perf-test, so that LZ4 has
                // something to compress.
                for (int j = 0; j < recordSize; j++)
                    value[j] = (byte) ('A' + random.nextInt(26));
                builder.append(0L, null, value);
            }
            builder.close();
        }
        buffer.flip();
        return buffer;
    }

    private int fetchAllRecords(Blackhole bh) {
        FetchResponseData.PartitionData partitionData = new FetchResponseData.PartitionData()
            .setPartitionIndex(TP.partition())
            .setRecords(MemoryRecords.readableRecords(recordsBuffer.duplicate()));
        CompletedFetch completedFetch = new CompletedFetch(log, subscriptions, decompressionBufferSupplier,
            TP, partitionData, metricAggregator, 0L);
        int count = 0;
        while (true) {
            List<ConsumerRecord<byte[], byte[]>> records = completedFetch.fetchRecords(
                fetchConfig, deserializers, fetchConfig.maxPollRecords);
            if (records.isEmpty())
                break;
            count += records.size();
            bh.consume(records);
        }
        completedFetch.drain();
        return count;
    }

    @Benchmark
    @OperationsPerInvocation(RECORD_COUNT)
    public int fetchRecords(Blackhole bh) {
        return fetchAllRecords(bh);
    }
}
