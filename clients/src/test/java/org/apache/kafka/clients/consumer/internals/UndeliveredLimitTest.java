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

import org.apache.kafka.clients.ApiVersions;
import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.Metadata;
import org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.UnsentRequest;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.FetchRequest;
import org.apache.kafka.common.requests.FetchResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.RequestTestUtils;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.utils.MockTime;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.common.utils.Timer;
import org.apache.kafka.common.utils.internals.BufferSupplier;
import org.apache.kafka.common.utils.internals.LogContext;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.common.requests.FetchMetadata.INVALID_SESSION_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * The network thread sends fetches only while the data that waits for the application is within
 * {@link UndeliveredLimit}, and no partition or broker keeps the others from getting data.
 */
public class UndeliveredLimitTest {

    private static final String TOPIC = "topic";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final int KIB = 1024;
    private static final int SESSION_ID = 123;
    /** 64 KiB for fetched data and 32 KiB for decoded data */
    private static final UndeliveredLimit LIMIT = new UndeliveredLimit(96 * KIB);
    private static final long FETCHED_LIMIT = 64 * KIB;
    private static final int FETCH_MAX_BYTES = 64 * KIB;
    private static final int PARTITION_MAX_BYTES = 8 * KIB;

    private static TopicPartition tp(int partition) {
        return new TopicPartition(TOPIC, partition);
    }

    private static List<TopicPartition> partitions(int from, int to) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (int i = from; i < to; i++)
            partitions.add(tp(i));
        return partitions;
    }

    @Test
    public void testTheTwoPartsAddUpToTheLimit() {
        UndeliveredLimit small = new UndeliveredLimit(96 * KIB);
        assertEquals(32 * KIB, small.decodedBytes());
        assertEquals(64 * KIB, small.quotaPerNode(1));
        assertEquals(16 * KIB, small.quotaPerNode(4));

        long mib = 1024 * 1024;
        UndeliveredLimit large = new UndeliveredLimit(256 * mib);
        assertEquals(32 * mib, large.decodedBytes());
        assertEquals(224 * mib, large.quotaPerNode(1));
    }

    /** The brokers always have more data than a request asks for, and the application reads nothing. */
    @Test
    public void testDataOfAllBrokersStaysWithinTheLimit() {
        Consumer consumer = new Consumer();
        List<FullResponseBroker> brokers = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            brokers.add(new FullResponseBroker(consumer, i, partitions(8 * i, 8 * i + 8)));
        consumer.start();

        for (int round = 0; round < 20; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            brokers.forEach(broker -> broker.answer(requests));
            assertTrue(consumer.fetchedBytes() <= FETCHED_LIMIT, consumer.fetchedBytes() + " bytes wait in round " + round);
        }
        assertTrue(consumer.fetchedBytes() > FETCHED_LIMIT / 2, consumer.fetchedBytes() + " bytes wait");
        assertEquals(0, consumer.stats().fetchesBeyondLimitCount.get());
        consumer.stats().nodeQuotas.values().forEach(node -> {
            assertEquals(FETCHED_LIMIT / 3, node.quotaBytes);
            assertTrue(node.peakBytes > 0 && node.peakBytes <= node.quotaBytes, node.peakBytes + " bytes of one broker");
        });
        assertEquals(3, consumer.stats().nodeQuotas.size());
    }

    /** The second request asks only for what is left of the quota. */
    @Test
    public void testRequestAsksForTheRestOfTheQuota() {
        Consumer consumer = new Consumer();
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 2));
        consumer.start();

        Map<Integer, FetchRequest> first = consumer.sendFetches();
        assertEquals(FETCHED_LIMIT, first.get(0).maxBytes());
        broker.answer(first);
        long used = consumer.fetchedBytes();
        assertTrue(used > 0 && used <= 2 * PARTITION_MAX_BYTES);

        assertEquals(FETCHED_LIMIT - used, consumer.sendFetches().get(0).maxBytes());
    }

    /** The application reads slowly. A fetch is sent only when half of the quota is free, so none asks for little. */
    @Test
    public void testNoFetchUntilHalfOfTheQuotaIsFree() {
        Consumer consumer = new Consumer();
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 8));
        SlowApplication application = new SlowApplication(consumer);
        consumer.start();

        int sent = 0;
        for (int round = 0; round < 300; round++) {
            long used = consumer.fetchedBytes();
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            if (!requests.isEmpty()) {
                sent++;
                assertTrue(used <= FETCHED_LIMIT / 2, "sent a fetch while " + used + " bytes wait");
                assertTrue(requests.get(0).maxBytes() >= FETCHED_LIMIT / 2, "asked for " + requests.get(0).maxBytes());
            }
            broker.answer(requests);
            application.readOneRecord();
        }
        assertTrue(sent > 3, sent + " fetches were sent");
    }

    /** (a) One partition always has data. New data of another one waits behind no more than two responses of it. */
    @Test
    public void testBusyPartitionDoesNotDelayAnotherOne() {
        Consumer consumer = new Consumer();
        BusyAndTrickleBroker broker = new BusyAndTrickleBroker(consumer, tp(0), tp(1));
        consumer.start();
        broker.answer(consumer.sendFetches());
        consumer.read(500);
        for (int round = 0; round < 10; round++)
            broker.answer(consumer.sendFetches());

        broker.trickleHasData = true;
        int readBefore = 0;
        while (true) {
            Set<TopicPartition> read = consumer.read(1);
            if (read.contains(tp(1)))
                break;
            assertTrue(++readBefore * FullResponseBroker.BATCH_BYTES <= 3 * PARTITION_MAX_BYTES,
                    readBefore + " records of the busy partition came first");
            broker.answer(consumer.sendFetches());
        }
    }

    /** (b) Data of paused partitions uses up the quota. The other partition of the broker still gets a small fetch. */
    @Test
    public void testPausedPartitionsDoNotStopTheOthers() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 8));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(8));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 9));
        consumer.start();
        waiting.pause();
        broker.answer(consumer.sendFetches());
        assertTrue(consumer.fetchedBytes() > FETCHED_LIMIT - PARTITION_MAX_BYTES, consumer.fetchedBytes() + " bytes wait");
        hoarder.pause();
        waiting.resume();

        for (int round = 1; round <= 5; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            assertEquals(Set.of(0), requests.keySet(), "no fetch in round " + round);
            assertEquals(PARTITION_MAX_BYTES, requests.get(0).maxBytes());
            assertEquals(round, consumer.stats().fetchesBeyondLimitCount.get());
            broker.answer(requests);
            // It is sent only once: its data can be returned, so the consumer waits for that.
            assertEquals(Map.of(), consumer.sendFetches());
            waiting.readAll();
        }
    }

    /** (c) One broker has used up its quota. The other one can still ask for a whole quota. */
    @Test
    public void testBrokerWithMuchDataDoesNotStopTheOthers() {
        Consumer consumer = new Consumer();
        FullResponseBroker greedyBroker = new FullResponseBroker(consumer, 0, partitions(0, 8));
        QuietBroker quietBroker = new QuietBroker(consumer, 1, partitions(8, 9));
        consumer.start();
        Map<Integer, FetchRequest> first = consumer.sendFetches();
        quietBroker.answer(first);
        consumer.read(500);
        greedyBroker.answer(first);

        for (int round = 0; round < 10; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            assertTrue(requests.containsKey(1), "no fetch in round " + round);
            assertEquals(FETCHED_LIMIT / 2, requests.get(1).maxBytes(), "in round " + round);
            greedyBroker.answer(requests);
            quietBroker.answer(requests);
        }
        assertEquals(0, consumer.stats().fetchesBeyondLimitCount.get());
    }

    /**
     * (d) A broker has forgotten the fetch session. It serves the partitions of the next request in the order of the
     * request, and not all may get data. So those that have none yet come first.
     */
    @Test
    public void testPartitionsWithoutDataComeFirstWhenTheSessionIsLost() {
        Consumer consumer = new Consumer();
        ForgetfulBroker broker = new ForgetfulBroker(consumer, partitions(0, 6));
        consumer.start();
        broker.answerWithoutData(consumer.sendFetches());
        consumer.read(500);
        broker.answerWithDataOf(consumer.sendFetches(), Set.of(tp(0), tp(1)));
        assertEquals(Set.of(tp(0), tp(1)), consumer.buffer.bufferedPartitions());
        broker.answerThatTheSessionIsUnknown(consumer.sendFetches());

        FetchRequest full = consumer.sendFetches().get(0);
        assertTrue(full.metadata().isFull());
        List<Integer> order = new ArrayList<>();
        full.fetchData(Map.of(TOPIC_ID, TOPIC)).keySet().forEach(tp -> order.add(tp.partition()));
        assertEquals(6, order.size());
        assertEquals(Set.of(0, 1), Set.copyOf(order.subList(4, 6)), "order " + order);
    }

    /**
     * A decoder works on the only fetch, and the broker does not answer. Nothing can be done, so the application
     * thread is not woken up. The end of the decode wakes it up.
     */
    @Test
    public void testNoWakeupWhileTheNextFetchIsDecoded() throws Exception {
        Consumer consumer = new Consumer();
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 1));
        consumer.start();
        broker.answer(consumer.sendFetches());
        // the broker does not answer this one
        assertEquals(Set.of(0), consumer.sendFetches().keySet());

        StuckDecoder decoder = new StuckDecoder(consumer.buffer.peek());
        try {
            consumer.read(1);
            consumer.takeWakeup();

            assertEquals(Map.of(), consumer.sendFetches());
            assertFalse(consumer.takeWakeup(), "woken up although the fetch is still being decoded");
        } finally {
            decoder.unblock();
        }
        assertTrue(consumer.takeWakeup());
        assertEquals(Set.of(tp(0)), consumer.read(1));
        assertEquals(Map.of(), consumer.sendFetches());
        assertTrue(consumer.takeWakeup(), "the rest of the fetch can be read");
    }

    /** The parts of a consumer that send fetches and return records, without threads. */
    private static final class Consumer {
        final ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(new LogContext(), AutoOffsetResetStrategy.EARLIEST);
        final FetchBuffer buffer = new FetchBuffer(new LogContext(), LIMIT);
        final Map<TopicPartition, Node> leaders = new LinkedHashMap<>();
        private final Map<Integer, UnsentRequest> inFlight = new HashMap<>();
        private final MockTime time = new MockTime();
        private final FetchMetricsManager metrics = mock(FetchMetricsManager.class);
        private final ConsumerMetadata metadata = new ConsumerMetadata(0, 0, Long.MAX_VALUE, false, false, subscriptions,
                new LogContext(), new ClusterResourceListeners());
        private final Deserializers<byte[], byte[]> deserializers =
                new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);
        private final FetchRequestManager manager = new FetchRequestManager(new LogContext(), time, metadata, subscriptions,
                config(500), buffer, metrics, mock(NetworkClientDelegate.class), new ApiVersions(), 100);

        private static FetchConfig config(int maxPollRecords) {
            return new FetchConfig(1, FETCH_MAX_BYTES, 0, PARTITION_MAX_BYTES, maxPollRecords, true, "",
                    IsolationLevel.READ_UNCOMMITTED);
        }

        void start() {
            subscriptions.assignFromUser(leaders.keySet());
            metadata.updateWithCurrentRequestVersion(RequestTestUtils.metadataUpdateWithIds(1, Map.of(TOPIC, leaders.size()),
                    Map.of(TOPIC, TOPIC_ID)), false, 0L);
            leaders.forEach((tp, node) -> subscriptions.seekUnvalidated(tp, new ConsumerSubscriptionState.FetchPosition(0,
                    Optional.empty(), new Metadata.LeaderAndEpoch(Optional.of(node), Optional.empty()))));
            leaders.keySet().forEach(subscriptions::completeValidation);
        }

        /** Returns the new requests by the ID of the broker. */
        Map<Integer, FetchRequest> sendFetches() {
            manager.createFetchRequests();
            Map<Integer, FetchRequest> requests = new HashMap<>();
            for (UnsentRequest unsent : manager.poll(time.milliseconds()).unsentRequests) {
                int node = unsent.node().get().id();
                inFlight.put(node, unsent);
                requests.put(node, (FetchRequest) unsent.requestBuilder().build());
            }
            return requests;
        }

        /** A response of a broker with a fetch session may leave out partitions without new data, except the first one. */
        void receive(int node, Errors error, int sessionId, LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data) {
            FetchResponse response = FetchResponse.of(error, 0, sessionId, data, List.of());
            inFlight.remove(node).handler().onComplete(new ClientResponse(
                    new RequestHeader(ApiKeys.FETCH, ApiKeys.FETCH.latestVersion(), "", 0), null, String.valueOf(node), 0, 0,
                    false, null, null, response));
        }

        /** Returns the partitions of the records that {@code poll()} would return. */
        Set<TopicPartition> read(int maxPollRecords) {
            return new FetchCollector<>(new LogContext(), metadata, subscriptions, config(maxPollRecords), deserializers,
                    metrics, time).collectFetch(buffer).records().keySet();
        }

        long fetchedBytes() {
            return buffer.bytesByNode().values().stream().mapToLong(Long::longValue).sum();
        }

        FetchBufferStats stats() {
            return buffer.stats();
        }

        /** Returns whether the application thread would be woken up. */
        boolean takeWakeup() {
            Timer timer = Time.SYSTEM.timer(Duration.ofMillis(500));
            buffer.awaitWakeup(timer);
            return !timer.isExpired();
        }
    }

    /** Has data of all its partitions without end, and sends as much as the request asks for. */
    private static final class FullResponseBroker {
        /** One batch has one record. */
        static final int BATCH_BYTES = KIB;
        private final Consumer consumer;
        private final int id;

        FullResponseBroker(Consumer consumer, int id, List<TopicPartition> partitions) {
            this.consumer = consumer;
            this.id = id;
            partitions.forEach(tp -> consumer.leaders.put(tp, new Node(id, "host", 9092)));
        }

        void answer(Map<Integer, FetchRequest> requests) {
            FetchRequest request = requests.get(id);
            if (request == null)
                return;
            LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data = new LinkedHashMap<>();
            int left = request.maxBytes();
            for (Map.Entry<TopicIdPartition, FetchRequest.PartitionData> entry : request.fetchData(Map.of(TOPIC_ID, TOPIC)).entrySet()) {
                int batches = Math.min(left, entry.getValue().maxBytes) / BATCH_BYTES;
                data.put(entry.getKey(), batches(entry.getKey(), entry.getValue().fetchOffset, batches));
                left -= batches * BATCH_BYTES;
            }
            consumer.receive(id, Errors.NONE, INVALID_SESSION_ID, data);
        }

        static FetchResponseData.PartitionData batches(TopicIdPartition tp, long offset, int batches) {
            ByteBuffer buffer = ByteBuffer.allocate(batches * BATCH_BYTES);
            int overhead = MemoryRecords.withRecords(Compression.NONE, new SimpleRecord(new byte[900])).sizeInBytes() - 900;
            for (int i = 0; i < batches; i++)
                buffer.put(MemoryRecords.withRecords(offset + i, Compression.NONE,
                        new SimpleRecord(new byte[BATCH_BYTES - overhead])).buffer());
            buffer.flip();
            return new FetchResponseData.PartitionData().setPartitionIndex(tp.partition()).setHighWatermark(Long.MAX_VALUE)
                    .setRecords(MemoryRecords.readableRecords(buffer));
        }
    }

    /** What a broker knows of a fetch session: the partitions, and where the next fetch of each starts. */
    private static final class FetchSession {
        private final LinkedHashMap<TopicIdPartition, Long> offsets = new LinkedHashMap<>();

        /** An incremental request has only the partitions that changed. */
        LinkedHashMap<TopicIdPartition, Long> update(FetchRequest request) {
            request.fetchData(Map.of(TOPIC_ID, TOPIC)).forEach((tp, asked) -> offsets.put(tp, asked.fetchOffset));
            return offsets;
        }
    }

    /** Has data of one partition without end. The other partition has nothing until {@link #trickleHasData} is set. */
    private static final class BusyAndTrickleBroker {
        private final Consumer consumer;
        private final TopicPartition trickle;
        boolean trickleHasData;
        private boolean firstAnswer = true;
        private final FetchSession offsets = new FetchSession();

        BusyAndTrickleBroker(Consumer consumer, TopicPartition busy, TopicPartition trickle) {
            this.consumer = consumer;
            this.trickle = trickle;
            List.of(busy, trickle).forEach(tp -> consumer.leaders.put(tp, new Node(0, "host", 9092)));
        }

        void answer(Map<Integer, FetchRequest> requests) {
            if (requests.isEmpty())
                return;
            LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data = new LinkedHashMap<>();
            offsets.update(requests.get(0)).forEach((tp, offset) -> {
                if (!tp.topicPartition().equals(trickle))
                    data.put(tp, FullResponseBroker.batches(tp, offset, PARTITION_MAX_BYTES / FullResponseBroker.BATCH_BYTES));
                else if (trickleHasData || firstAnswer)
                    data.put(tp, FullResponseBroker.batches(tp, offset, trickleHasData ? 1 : 0));
            });
            firstAnswer = false;
            consumer.receive(0, Errors.NONE, SESSION_ID, data);
        }
    }

    /** Has no new data. It answers each request with nothing. */
    private static final class QuietBroker {
        private final Consumer consumer;
        private final int id;

        QuietBroker(Consumer consumer, int id, List<TopicPartition> partitions) {
            this.consumer = consumer;
            this.id = id;
            partitions.forEach(tp -> consumer.leaders.put(tp, new Node(id, "host", 9092)));
        }

        void answer(Map<Integer, FetchRequest> requests) {
            LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data = new LinkedHashMap<>();
            if (requests.get(id).metadata().isFull())
                requests.get(id).fetchData(Map.of(TOPIC_ID, TOPIC)).forEach((tp, asked) ->
                        data.put(tp, FullResponseBroker.batches(tp, asked.fetchOffset, 0)));
            consumer.receive(id, Errors.NONE, SESSION_ID, data);
        }
    }

    /** Has a fetch session until it says that it does not know it. */
    private static final class ForgetfulBroker {
        private final Consumer consumer;
        private final FetchSession session = new FetchSession();

        ForgetfulBroker(Consumer consumer, List<TopicPartition> partitions) {
            this.consumer = consumer;
            partitions.forEach(tp -> consumer.leaders.put(tp, new Node(0, "host", 9092)));
        }

        void answerWithoutData(Map<Integer, FetchRequest> requests) {
            LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data = new LinkedHashMap<>();
            session.update(requests.get(0)).forEach((tp, offset) -> data.put(tp, FullResponseBroker.batches(tp, offset, 0)));
            consumer.receive(0, Errors.NONE, SESSION_ID, data);
        }

        void answerWithDataOf(Map<Integer, FetchRequest> requests, Set<TopicPartition> partitions) {
            LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data = new LinkedHashMap<>();
            session.update(requests.get(0)).forEach((tp, offset) -> {
                if (partitions.contains(tp.topicPartition()))
                    data.put(tp, FullResponseBroker.batches(tp, offset, 1));
            });
            consumer.receive(0, Errors.NONE, SESSION_ID, data);
        }

        void answerThatTheSessionIsUnknown(Map<Integer, FetchRequest> requests) {
            assertEquals(Set.of(0), requests.keySet());
            consumer.receive(0, Errors.FETCH_SESSION_ID_NOT_FOUND, INVALID_SESSION_ID, new LinkedHashMap<>());
        }
    }

    /** Reads one record in each poll. */
    private static final class SlowApplication {
        private final Consumer consumer;

        SlowApplication(Consumer consumer) {
            this.consumer = consumer;
        }

        void readOneRecord() {
            consumer.read(1);
        }
    }

    /** Partitions that the application pauses while their data waits. It never resumes them. */
    private static final class PausedHoarder {
        private final Consumer consumer;
        private final List<TopicPartition> partitions;

        PausedHoarder(Consumer consumer, List<TopicPartition> partitions) {
            this.consumer = consumer;
            this.partitions = partitions;
        }

        void pause() {
            partitions.forEach(consumer.subscriptions::pause);
        }
    }

    /** A partition that the application wants to read. */
    private static final class WaitingPartition {
        private final Consumer consumer;
        private final TopicPartition partition;

        WaitingPartition(Consumer consumer, TopicPartition partition) {
            this.consumer = consumer;
            this.partition = partition;
        }

        void pause() {
            consumer.subscriptions.pause(partition);
        }

        void resume() {
            consumer.subscriptions.resume(partition);
        }

        void readAll() {
            assertEquals(Set.of(partition), consumer.read(500));
            assertEquals(Set.of(), consumer.read(500));
        }
    }

    /** A decoder thread that does not get further than the first record of a fetch until {@link #unblock()}. */
    private static final class StuckDecoder {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);
        private final Thread thread;

        StuckDecoder(CompletedFetch fetch) throws InterruptedException {
            Deserializer<byte[]> values = (topic, data) -> {
                started.countDown();
                try {
                    proceed.await();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                return data;
            };
            thread = new Thread(() -> fetch.predecode(Consumer.config(500),
                    new Deserializers<>(new ByteArrayDeserializer(), values, null), BufferSupplier.create(), new DecodedBytesLimit(0)));
            thread.start();
            assertTrue(started.await(TestUtils.DEFAULT_MAX_WAIT_MS, TimeUnit.MILLISECONDS));
        }

        void unblock() throws InterruptedException {
            proceed.countDown();
            thread.join(TestUtils.DEFAULT_MAX_WAIT_MS);
            assertFalse(thread.isAlive());
        }
    }
}
