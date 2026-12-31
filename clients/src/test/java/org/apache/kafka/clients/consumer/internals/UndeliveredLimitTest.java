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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.internals.NetworkClientDelegate.UnsentRequest;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.DisconnectException;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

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
    private static final long LIMIT = 96 * KIB;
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
        long mib = 1024 * 1024;
        for (long limit : new long[]{96 * KIB, 128 * mib, 256 * mib}) {
            UndeliveredLimit undelivered = new UndeliveredLimit(limit);
            long decoded = Math.min(32 * mib, limit / 3);
            assertTrue(undelivered.decoded().tryReserve(decoded));
            assertFalse(undelivered.decoded().tryReserve(1));
            undelivered.plan(Set.of(0), FETCH_MAX_BYTES);
            assertEquals(limit - decoded, undelivered.stats().nodeQuotas.get(0).quotaBytes);
            undelivered.plan(Set.of(0, 1, 2, 3), FETCH_MAX_BYTES);
            assertEquals((limit - decoded) / 4, undelivered.stats().nodeQuotas.get(3).quotaBytes);
        }
    }

    /** The brokers always have more data than a request asks for, and the application reads nothing. */
    @Test
    public void testDataOfAllBrokersStaysWithinTheLimit() {
        Consumer consumer = new Consumer();
        List<FullResponseBroker> brokers = new ArrayList<>();
        for (int i = 0; i < 3; i++)
            brokers.add(new FullResponseBroker(consumer, i, partitions(2 * i, 2 * i + 2)));
        consumer.start();

        for (int round = 0; round < 20; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            brokers.forEach(broker -> broker.answer(requests));
            assertTrue(consumer.fetchedBytes() <= FETCHED_LIMIT, consumer.fetchedBytes() + " bytes wait in round " + round);
        }
        assertTrue(consumer.fetchedBytes() > FETCHED_LIMIT / 2, consumer.fetchedBytes() + " bytes wait");
        assertTrue(consumer.stats().chargedPeakBytes.get() <= FETCHED_LIMIT, consumer.stats().chargedPeakBytes + " bytes at the peak");
        assertEquals(0, consumer.stats().oversizedResponseCount.get());
        consumer.stats().nodeQuotas.values().forEach(node -> {
            assertEquals(FETCHED_LIMIT / 3, node.quotaBytes);
            assertTrue(node.peakBytes > 0 && node.peakBytes <= node.quotaBytes, node.peakBytes + " bytes of one broker");
        });
        assertEquals(3, consumer.stats().nodeQuotas.size());
    }

    /** One response is as large as allowed and is not read yet. The next one still fits, and the third one waits. */
    @Test
    public void testTwoFullResponsesFit() {
        Consumer consumer = new Consumer();
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 4));
        consumer.start();

        for (int i = 1; i <= 2; i++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            assertEquals(FETCHED_LIMIT / 2, requests.get(0).maxBytes());
            broker.answer(requests);
            assertEquals(i * FETCHED_LIMIT / 2, consumer.fetchedBytes());
        }
        assertEquals(Map.of(), consumer.sendFetches());
    }

    /**
     * Data of paused partitions uses more than half of the quota, and the application reads another one slowly. A fetch
     * is sent only when half of the quota is free, so the consumer does not send many small fetches.
     */
    @Test
    public void testNoFetchUntilHalfOfTheQuotaIsFree() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 5));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 6));
        SlowApplication application = new SlowApplication(consumer);
        consumer.start();
        broker.answer(consumer.sendFetches());
        hoarder.pause();

        int sent = 0;
        for (int round = 0; round < 100; round++) {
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

    /** Two responses have data of the same paused partitions. Without the first one, the second one is useless. */
    @Test
    public void testLaterDataOfADroppedPartitionIsDroppedToo() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 3));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(3));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 4));
        consumer.start();
        waiting.pause();
        broker.answer(consumer.sendFetches());
        broker.answer(consumer.sendFetches());
        assertEquals(6 * PARTITION_MAX_BYTES, consumer.fetchedBytes());
        hoarder.pause();
        waiting.resume();

        assertEquals(Map.of(), consumer.sendFetches());
        assertEquals(Set.of(), consumer.read(500));
        assertEquals(6, consumer.stats().pausedDropCount.get());
        assertEquals(0, consumer.fetchedBytes());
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

    /**
     * (b) Data of paused partitions uses up the quota, and another partition of the broker needs room. The paused data is
     * dropped, so the total stays within the limit. After a resume no record is missing.
     */
    @Test
    public void testPausedDataIsDroppedWhenAnotherPartitionNeedsRoom() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 4));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(4));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 5));
        consumer.start();
        waiting.pause();
        broker.answer(consumer.sendFetches());
        broker.answer(consumer.sendFetches());
        assertTrue(consumer.fetchedBytes() > FETCHED_LIMIT - PARTITION_MAX_BYTES, consumer.fetchedBytes() + " bytes wait");
        hoarder.pause();
        waiting.resume();

        consumer.takeWakeup();
        assertEquals(Map.of(), consumer.sendFetches(), "there is no room yet");
        assertTrue(consumer.takeWakeup(), "the application thread is asked to drop data");
        assertEquals(Set.of(), consumer.read(500));
        long dropped = consumer.stats().pausedDropCount.get();
        assertEquals(8, dropped);
        assertTrue(consumer.stats().pausedDropBytes.get() > FETCHED_LIMIT - PARTITION_MAX_BYTES);
        for (int round = 1; round <= 5; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            assertEquals(Set.of(0), requests.keySet(), "no fetch in round " + round);
            assertTrue(requests.get(0).maxBytes() >= FETCHED_LIMIT / 2);
            broker.answer(requests);
            waiting.readAll();
        }
        assertEquals(dropped, consumer.stats().pausedDropCount.get());

        hoarder.resume();
        for (int round = 0; round < 5; round++) {
            broker.answer(consumer.sendFetches());
            consumer.read(500);
        }
        hoarder.partitions.forEach(tp -> assertTrue(consumer.nextOffsets.get(tp) > 0, tp + " was not read"));
        assertTrue(consumer.stats().chargedPeakBytes.get() <= FETCHED_LIMIT);
    }

    /** Paused data that is not in the way stays, so it is not fetched again. */
    @Test
    public void testPausedDataStaysWhileThereIsRoom() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 2));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(2));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 3));
        consumer.start();
        waiting.pause();
        broker.answer(consumer.sendFetches());
        hoarder.pause();
        waiting.resume();

        for (int round = 0; round < 20; round++) {
            broker.answer(consumer.sendFetches());
            waiting.readAll();
        }
        assertEquals(0, consumer.stats().pausedDropCount.get());
        hoarder.resume();
        assertEquals(Set.of(tp(0), tp(1)), consumer.read(500));
    }

    /**
     * The application reads its partitions in turn and pauses the others, and it pauses each one before its data has
     * arrived. All the data together does not fit. Still each partition gets its turn, and the drops do not go on without
     * a record in between.
     */
    @Test
    public void testDropsDoNotRepeatWithoutProgress() {
        Consumer consumer = new Consumer();
        ImpatientApplication application = new ImpatientApplication(consumer,
                List.of(partitions(0, 6), partitions(6, 12), partitions(12, 18), partitions(18, 24)));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 24));
        consumer.start();

        int turnsWithoutRecords = 0;
        for (int turn = 0; turn < 200; turn++) {
            turnsWithoutRecords = application.takeTurn(broker) ? 0 : turnsWithoutRecords + 1;
            assertTrue(turnsWithoutRecords < 12, "no records in " + turnsWithoutRecords + " turns, dropped "
                    + consumer.stats().pausedDropCount + " fetches");
        }
        assertTrue(consumer.stats().pausedDropCount.get() > 0, "this test needs drops");
        assertEquals(0, consumer.stats().staleDropCount.get(), "data that can be returned was taken for stale");
        assertTrue(consumer.stats().chargedPeakBytes.get() <= FETCHED_LIMIT);
    }

    /** A decoder thread still reads a dropped fetch, so its room is not free yet. Nothing else is dropped for that. */
    @Test
    public void testNothingMoreIsDroppedWhileADecoderFinishes() throws Exception {
        Consumer consumer = new Consumer();
        PausedHoarder first = new PausedHoarder(consumer, partitions(0, 4));
        PausedHoarder second = new PausedHoarder(consumer, partitions(4, 8));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(8));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 9));
        consumer.start();
        waiting.pause();
        second.pause();
        broker.answer(consumer.sendFetches());
        first.pause();
        second.resume();
        broker.answer(consumer.sendFetches());
        second.pause();
        waiting.resume();

        StuckDecoder decoder = new StuckDecoder(consumer.buffer.peek());
        try {
            for (int round = 0; round < 3; round++) {
                assertEquals(Map.of(), consumer.sendFetches(), "the decoder still keeps the response");
                consumer.read(500);
            }
            assertEquals(4, consumer.stats().pausedDropCount.get());
        } finally {
            decoder.unblock();
        }
        assertEquals(Set.of(0), consumer.sendFetches().keySet());
        second.resume();
        assertEquals(Set.copyOf(second.partitions), consumer.read(500));
    }

    /** The application pauses the partition that needed room, before its next poll drops anything. */
    @Test
    public void testNothingIsDroppedWhenTheRoomIsNotNeededAnyMore() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 4));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(4));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 5));
        consumer.start();
        waiting.pause();
        broker.answer(consumer.sendFetches());
        broker.answer(consumer.sendFetches());
        hoarder.pause();
        waiting.resume();
        assertEquals(Map.of(), consumer.sendFetches());

        waiting.pause();
        consumer.read(500);
        assertEquals(0, consumer.stats().pausedDropCount.get());
    }

    /** Paused data of one broker uses the whole limit, and two brokers need room. One poll frees enough for both. */
    @Test
    public void testOnePollFreesTheRoomForAllBrokers() {
        Consumer consumer = new Consumer();
        PausedHoarder first = new PausedHoarder(consumer, partitions(0, 4));
        PausedHoarder second = new PausedHoarder(consumer, partitions(4, 8));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(8));
        WaitingPartition waitingAtOtherBroker = new WaitingPartition(consumer, tp(9));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 9));
        new FullResponseBroker(consumer, 1, partitions(9, 10));
        consumer.start();
        waiting.pause();
        waitingAtOtherBroker.pause();
        second.pause();
        broker.answer(consumer.sendFetches());
        first.pause();
        second.resume();
        broker.answer(consumer.sendFetches());
        second.pause();
        assertEquals(FETCHED_LIMIT, consumer.fetchedBytes());

        waiting.resume();
        waitingAtOtherBroker.resume();
        assertEquals(Map.of(), consumer.sendFetches());
        consumer.read(500);
        assertEquals(Set.of(0, 1), consumer.sendFetches().keySet());
    }

    /**
     * Two brokers use the whole limit, and a third broker needs room. The data of one broker is still being read, so it
     * must stay. The data of the other one is paused, and it is dropped whatever the order of the brokers is.
     */
    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testPausedDataMakesRoomThoughAnotherBrokerIsOverItsQuota(int slowlyReadBroker) {
        Consumer consumer = new Consumer();
        int pausedBroker = 1 - slowlyReadBroker;
        FullResponseBroker slowlyRead = new FullResponseBroker(consumer, slowlyReadBroker, partitions(0, 2));
        FullResponseBroker paused = new FullResponseBroker(consumer, pausedBroker, partitions(2, 4));
        FullResponseBroker needsRoom = new FullResponseBroker(consumer, 2, partitions(4, 5));
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(2, 4));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(4));
        SlowApplication application = new SlowApplication(consumer);
        consumer.start();
        waiting.pause();
        for (int i = 0; i < 2; i++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            slowlyRead.answer(requests);
            paused.answer(requests);
        }
        assertEquals(FETCHED_LIMIT, consumer.fetchedBytes());
        hoarder.pause();
        waiting.resume();
        assertEquals(Map.of(), consumer.sendFetches());

        application.readOneRecord();
        Map<Integer, FetchRequest> requests = consumer.sendFetches();
        assertTrue(requests.containsKey(2), "nothing was dropped for the broker that needs room");
        needsRoom.answer(requests);
        assertEquals(Set.copyOf(List.of(tp(0), tp(1), tp(4))), consumer.read(500));
        assertTrue(consumer.stats().chargedPeakBytes.get() <= FETCHED_LIMIT);
    }

    /** The network thread asks for room for another broker, just when a poll is about to answer the request before. */
    @Test
    public void testRequestThatArrivesDuringAPollIsNotLost() throws Exception {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, List.of(tp(0), tp(1), tp(3), tp(4)));
        WaitingPartition waitedBefore = new WaitingPartition(consumer, tp(2));
        WaitingPartition waitsNow = new WaitingPartition(consumer, tp(5));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 3));
        FullResponseBroker otherBroker = new FullResponseBroker(consumer, 1, partitions(3, 6));
        consumer.start();
        waitedBefore.pause();
        waitsNow.pause();
        for (int i = 0; i < 2; i++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            broker.answer(requests);
            otherBroker.answer(requests);
        }
        hoarder.pause();
        waitedBefore.resume();
        assertEquals(Map.of(), consumer.sendFetches());
        waitedBefore.pause();
        waitsNow.resume();

        StoppedNetworkThread networkThread = new StoppedNetworkThread(consumer, Map.of(1, Set.of(tp(5))));
        PollingThread poll = new PollingThread(consumer);
        poll.waitUntilBlocked();
        networkThread.finish();
        poll.finish();

        assertEquals(Set.of(1), consumer.sendFetches().keySet(), "the poll forgot the new request");
    }

    /**
     * The application seeks away from data that uses up the quota of a broker, while it reads data of another broker
     * slowly. The old data is never returned, so it does not keep the partitions from getting new data.
     */
    @Test
    public void testDataFromBeforeASeekGivesItsRoomBack() {
        Consumer consumer = new Consumer();
        FullResponseBroker slowlyRead = new FullResponseBroker(consumer, 1, partitions(4, 5));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 4));
        SlowApplication application = new SlowApplication(consumer);
        consumer.start();
        Map<Integer, FetchRequest> first = consumer.sendFetches();
        slowlyRead.answer(first);
        application.readOneRecord();
        broker.answer(first);
        broker.answer(consumer.sendFetches());
        application.seek(partitions(0, 4), 1000);

        Map<Integer, FetchRequest> requests = Map.of();
        for (int round = 0; round < 3 && !requests.containsKey(0); round++) {
            requests = consumer.sendFetches();
            application.readOneRecord();
        }
        assertTrue(requests.containsKey(0), "the old data keeps the broker from getting a fetch");
        requests.get(0).fetchData(Map.of(TOPIC_ID, TOPIC)).forEach((tp, asked) -> assertEquals(1000, asked.fetchOffset));
        assertEquals(0, consumer.stats().pausedDropCount.get());
        Set<TopicPartition> read = new HashSet<>();
        for (int round = 0; round < 4; round++) {
            broker.answer(requests);
            read.addAll(consumer.read(500));
            requests = consumer.sendFetches();
        }
        assertEquals(Set.copyOf(partitions(0, 5)), read);
    }

    /** Partitions are revoked while their data waits behind data that is read slowly. Another broker needs the room. */
    @Test
    public void testDataOfRevokedPartitionsGivesItsRoomBack() {
        Consumer consumer = new Consumer();
        WaitingPartition slowlyRead = new WaitingPartition(consumer, tp(0));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(4));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 4));
        FullResponseBroker otherBroker = new FullResponseBroker(consumer, 1, partitions(4, 5));
        SlowApplication application = new SlowApplication(consumer);
        consumer.start();
        waiting.pause();
        broker.answer(consumer.sendFetches());
        slowlyRead.pause();
        broker.answer(consumer.sendFetches());
        slowlyRead.resume();
        application.readOneRecord();

        new Rebalance(consumer).revoke(partitions(1, 4));
        waiting.resume();
        Map<Integer, FetchRequest> requests = Map.of();
        for (int round = 0; round < 3 && !requests.containsKey(1); round++) {
            requests = consumer.sendFetches();
            application.readOneRecord();
        }
        assertTrue(requests.containsKey(1), "data of revoked partitions keeps the other broker from getting a fetch");
        otherBroker.answer(requests);
        assertEquals(Set.of(tp(0), tp(4)), consumer.read(500));
    }

    /** There are more brokers than bytes. This must not turn off the limit. */
    @Test
    public void testTinyLimitIsNotExceeded() {
        Consumer consumer = new Consumer(3, FETCH_MAX_BYTES);
        for (int i = 0; i < 3; i++)
            new FullResponseBroker(consumer, i, partitions(i, i + 1));
        consumer.start();
        assertFalse(consumer.sendFetches().isEmpty());
        assertTrue(consumer.stats().chargedPeakBytes.get() <= 2, consumer.stats().chargedPeakBytes + " bytes at the peak");
    }

    /** With a small fetch.max.bytes a fetch needs less than half of the quota, so paused data can stay. */
    @Test
    public void testSmallFetchNeedsOnlyItsOwnRoom() {
        Consumer consumer = new Consumer(LIMIT, PARTITION_MAX_BYTES);
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 5));
        WaitingPartition waiting = new WaitingPartition(consumer, tp(5));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 6));
        consumer.start();
        waiting.pause();
        hoarder.pause();
        for (TopicPartition partition : hoarder.partitions) {
            consumer.subscriptions.resume(partition);
            broker.answer(consumer.sendFetches());
            consumer.subscriptions.pause(partition);
        }
        assertEquals(5 * PARTITION_MAX_BYTES, consumer.fetchedBytes());

        waiting.resume();
        for (int round = 0; round < 3; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            assertEquals(Set.of(0), requests.keySet(), "no fetch in round " + round);
            broker.answer(requests);
            waiting.readAll();
        }
        assertEquals(0, consumer.stats().pausedDropCount.get());
    }

    /** One partition of a response is not read. It keeps the whole response, so the whole response counts. */
    @Test
    public void testOneSmallPartKeepsTheWholeResponseCounted() {
        Consumer consumer = new Consumer();
        PausedHoarder hoarder = new PausedHoarder(consumer, partitions(0, 1));
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 4));
        consumer.start();
        broker.answer(consumer.sendFetches());
        long response = consumer.fetchedBytes();
        hoarder.pause();

        assertEquals(Set.copyOf(partitions(1, 4)), consumer.read(500));
        assertEquals(response, consumer.fetchedBytes());
        hoarder.resume();
        assertEquals(Set.of(tp(0)), consumer.read(500));
        assertEquals(0, consumer.fetchedBytes());
    }

    /** A broker returns a batch that is larger than the request allows. That is counted, and it can be read. */
    @Test
    public void testOneBatchThatIsTooLargeIsCounted() {
        Consumer consumer = new Consumer();
        HugeBatchBroker broker = new HugeBatchBroker(consumer, tp(0));
        consumer.start();
        broker.answer(consumer.sendFetches());

        assertEquals(1, consumer.stats().oversizedResponseCount.get());
        assertEquals(consumer.fetchedBytes() - FETCHED_LIMIT / 2, consumer.stats().oversizedResponseBytes.get());
        assertEquals(Map.of(), consumer.sendFetches());
        assertEquals(Set.of(tp(0)), consumer.read(2));
        assertEquals(Set.of(0), consumer.sendFetches().keySet());
    }

    /** Data of one broker uses the whole limit. Then partitions of a second one are added. The total does not grow. */
    @Test
    public void testAnotherBrokerDoesNotRaiseTheTotal() {
        Consumer consumer = new Consumer();
        FullResponseBroker first = new FullResponseBroker(consumer, 0, partitions(0, 4));
        FullResponseBroker second = new FullResponseBroker(consumer, 1, partitions(4, 8));
        PausedHoarder partitionsOfSecond = new PausedHoarder(consumer, partitions(4, 8));
        consumer.start();
        partitionsOfSecond.pause();
        first.answer(consumer.sendFetches());
        first.answer(consumer.sendFetches());
        assertEquals(FETCHED_LIMIT, consumer.fetchedBytes());
        partitionsOfSecond.resume();

        int fetchesFromSecond = 0;
        for (int round = 0; round < 20; round++) {
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            fetchesFromSecond += requests.containsKey(1) ? 1 : 0;
            first.answer(requests);
            second.answer(requests);
            consumer.read(4);
        }
        assertTrue(fetchesFromSecond > 0);
        assertTrue(consumer.stats().chargedPeakBytes.get() <= FETCHED_LIMIT, consumer.stats().chargedPeakBytes + " bytes at the peak");
    }

    /** A request that fails gives its room back. */
    @Test
    public void testFailedRequestGivesItsRoomBack() {
        Consumer consumer = new Consumer();
        BrokenBroker broker = new BrokenBroker(consumer, tp(0));
        consumer.start();
        for (int round = 0; round < 3; round++) {
            assertEquals(FETCHED_LIMIT / 2, consumer.sendFetches().get(0).maxBytes(), "in round " + round);
            assertEquals(FETCHED_LIMIT / 2, consumer.stats().chargedBytes.get());
            broker.disconnect();
            assertEquals(0, consumer.stats().chargedBytes.get());
        }
    }

    /** (c) One broker has used up its quota. The other one can still send its fetches. */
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
            assertEquals(FETCHED_LIMIT / 4, requests.get(1).maxBytes(), "in round " + round);
            greedyBroker.answer(requests);
            quietBroker.answer(requests);
        }
        assertEquals(0, consumer.stats().pausedDropCount.get());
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

    /**
     * The network thread looks at the data while the application reads it. Between the records and the new position, the
     * data looks as if it does not continue from the position. It is not stale.
     */
    @Test
    public void testDataThatIsBeingReadIsNotStale() {
        Consumer consumer = new Consumer();
        FullResponseBroker broker = new FullResponseBroker(consumer, 0, partitions(0, 2));
        ApplicationInTheMiddleOfAPoll application = new ApplicationInTheMiddleOfAPoll(consumer);
        consumer.start();
        broker.answer(consumer.sendFetches());
        application.takeRecordsButKeepThePosition();
        consumer.takeWakeup();

        assertEquals(Set.of(0), consumer.sendFetches().keySet());
        assertFalse(consumer.takeWakeup(), "woken up to drop the data that is being read");
    }

    /** The parts of a consumer that send fetches and return records, without threads. */
    private static final class Consumer {
        final ConsumerSubscriptionState subscriptions = new ConsumerSubscriptionState(new LogContext(), AutoOffsetResetStrategy.EARLIEST);
        final FetchBuffer buffer;
        /** Where the application is in each partition. */
        final Map<TopicPartition, Long> nextOffsets = new HashMap<>();
        final Map<TopicPartition, Node> leaders = new LinkedHashMap<>();
        private final Map<Integer, UnsentRequest> inFlight = new HashMap<>();
        private final MockTime time = new MockTime();
        private final FetchMetricsManager metrics = mock(FetchMetricsManager.class);
        private final ConsumerMetadata metadata = new ConsumerMetadata(0, 0, Long.MAX_VALUE, false, false, subscriptions,
                new LogContext(), new ClusterResourceListeners());
        private final Deserializers<byte[], byte[]> deserializers =
                new Deserializers<>(new ByteArrayDeserializer(), new ByteArrayDeserializer(), null);
        private final FetchRequestManager manager;

        Consumer() {
            this(LIMIT, FETCH_MAX_BYTES);
        }

        Consumer(long limit, int fetchMaxBytes) {
            buffer = new FetchBuffer(new LogContext(), new UndeliveredLimit(limit));
            manager = new FetchRequestManager(new LogContext(), time, metadata, subscriptions,
                    config(500, fetchMaxBytes), buffer, metrics, mock(NetworkClientDelegate.class), new ApiVersions(), 100);
        }

        private static FetchConfig config(int maxPollRecords) {
            return config(maxPollRecords, FETCH_MAX_BYTES);
        }

        private static FetchConfig config(int maxPollRecords, int fetchMaxBytes) {
            return new FetchConfig(1, fetchMaxBytes, 0, PARTITION_MAX_BYTES, maxPollRecords, true, "",
                    IsolationLevel.READ_UNCOMMITTED);
        }

        void start() {
            subscriptions.assignFromUser(leaders.keySet());
            metadata.updateWithCurrentRequestVersion(RequestTestUtils.metadataUpdateWithIds(1, Map.of(TOPIC, leaders.size()),
                    Map.of(TOPIC, TOPIC_ID)), false, 0L);
            leaders.keySet().forEach(tp -> seek(tp, 0));
        }

        void seek(TopicPartition tp, long offset) {
            subscriptions.seekUnvalidated(tp, new ConsumerSubscriptionState.FetchPosition(offset, Optional.empty(),
                    new Metadata.LeaderAndEpoch(Optional.of(leaders.get(tp)), Optional.empty())));
            subscriptions.completeValidation(tp);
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

        /** Returns the partitions of the records that {@code poll()} would return. No record may be missing. */
        Set<TopicPartition> read(int maxPollRecords) {
            Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> records = new FetchCollector<>(new LogContext(), metadata,
                    subscriptions, config(maxPollRecords), deserializers, metrics, time).collectFetch(buffer).records();
            records.forEach((tp, list) -> list.forEach(record -> {
                assertEquals(nextOffsets.getOrDefault(tp, 0L), record.offset(), "next record of " + tp);
                nextOffsets.put(tp, record.offset() + 1);
            }));
            return records.keySet();
        }

        /** The bytes of the responses that something still keeps. */
        long fetchedBytes() {
            return buffer.stats().nodeQuotas.values().stream().mapToLong(node -> node.usedBytes).sum();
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

    /** Its next batch is always larger than what the consumer may ask for. */
    private static final class HugeBatchBroker {
        private final Consumer consumer;

        HugeBatchBroker(Consumer consumer, TopicPartition partition) {
            this.consumer = consumer;
            consumer.leaders.put(partition, new Node(0, "host", 9092));
        }

        void answer(Map<Integer, FetchRequest> requests) {
            LinkedHashMap<TopicIdPartition, FetchResponseData.PartitionData> data = new LinkedHashMap<>();
            requests.get(0).fetchData(Map.of(TOPIC_ID, TOPIC)).forEach((tp, asked) -> data.put(tp,
                    new FetchResponseData.PartitionData().setPartitionIndex(tp.partition()).setHighWatermark(Long.MAX_VALUE)
                            .setRecords(MemoryRecords.withRecords(asked.fetchOffset, Compression.NONE,
                                    new SimpleRecord(new byte[(int) FETCHED_LIMIT + KIB])))));
            consumer.receive(0, Errors.NONE, INVALID_SESSION_ID, data);
        }
    }

    /** Closes the connection in place of an answer. */
    private static final class BrokenBroker {
        private final Consumer consumer;

        BrokenBroker(Consumer consumer, TopicPartition partition) {
            this.consumer = consumer;
            consumer.leaders.put(partition, new Node(0, "host", 9092));
        }

        void disconnect() {
            consumer.inFlight.remove(0).handler().onFailure(0, new DisconnectException());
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

        void seek(List<TopicPartition> partitions, long offset) {
            partitions.forEach(tp -> {
                consumer.seek(tp, offset);
                consumer.nextOffsets.put(tp, offset);
            });
        }
    }

    /** An application whose poll has taken records out of the buffer and has not moved its position yet. */
    private static final class ApplicationInTheMiddleOfAPoll {
        private final Consumer consumer;

        ApplicationInTheMiddleOfAPoll(Consumer consumer) {
            this.consumer = consumer;
        }

        void takeRecordsButKeepThePosition() {
            consumer.read(1);
            assertEquals(1, consumer.buffer.nextInLineFetch().fetchRecords(Consumer.config(1), consumer.deserializers, 1).size());
        }
    }

    /** Takes partitions away from the consumer. */
    private static final class Rebalance {
        private final Consumer consumer;

        Rebalance(Consumer consumer) {
            this.consumer = consumer;
        }

        void revoke(List<TopicPartition> partitions) {
            Set<TopicPartition> left = new HashSet<>(consumer.leaders.keySet());
            partitions.forEach(left::remove);
            consumer.subscriptions.assignFromUser(left);
        }
    }

    /** Resumes one group of partitions, polls once, and pauses them again, whether data has arrived or not. */
    private static final class ImpatientApplication {
        private final Consumer consumer;
        private final List<List<TopicPartition>> groups;
        private int turn;

        ImpatientApplication(Consumer consumer, List<List<TopicPartition>> groups) {
            this.consumer = consumer;
            this.groups = groups;
        }

        /** Returns whether it got records. */
        boolean takeTurn(FullResponseBroker broker) {
            for (int i = 0; i < groups.size(); i++) {
                if (i == turn % groups.size())
                    groups.get(i).forEach(consumer.subscriptions::resume);
                else
                    groups.get(i).forEach(consumer.subscriptions::pause);
            }
            turn++;
            Set<TopicPartition> read = consumer.read(5);
            Map<Integer, FetchRequest> requests = consumer.sendFetches();
            if (requests.isEmpty() && read.isEmpty()) {
                // the poll goes on after the wakeup
                consumer.read(5);
                requests = consumer.sendFetches();
            }
            groups.forEach(group -> group.forEach(consumer.subscriptions::pause));
            broker.answer(requests);
            return !read.isEmpty();
        }
    }

    /** Partitions that the application pauses while their data waits. */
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

        void resume() {
            partitions.forEach(consumer.subscriptions::resume);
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

    /** A network thread that stops in the middle of its request for room until {@link #finish()}. */
    private static final class StoppedNetworkThread {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch proceed = new CountDownLatch(1);
        private final Thread thread;

        StoppedNetworkThread(Consumer consumer, Map<Integer, Set<TopicPartition>> waitingForRoom) throws InterruptedException {
            Map<Integer, Set<TopicPartition>> stopsWhenRead = new HashMap<>(waitingForRoom) {
                @Override
                public void forEach(BiConsumer<? super Integer, ? super Set<TopicPartition>> action) {
                    started.countDown();
                    try {
                        proceed.await();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                    super.forEach(action);
                }
            };
            thread = new Thread(() -> consumer.buffer.askToDropData(stopsWhenRead, false, consumer.subscriptions));
            thread.start();
            assertTrue(started.await(TestUtils.DEFAULT_MAX_WAIT_MS, TimeUnit.MILLISECONDS));
        }

        void finish() throws InterruptedException {
            proceed.countDown();
            thread.join(TestUtils.DEFAULT_MAX_WAIT_MS);
            assertFalse(thread.isAlive());
        }
    }

    /** An application thread that polls once. */
    private static final class PollingThread {
        private final Thread thread;

        PollingThread(Consumer consumer) {
            thread = new Thread(() -> consumer.read(500));
            thread.start();
        }

        void waitUntilBlocked() throws InterruptedException {
            TestUtils.waitForCondition(() -> thread.getState() == Thread.State.WAITING, "the poll does not wait for the buffer");
        }

        void finish() throws InterruptedException {
            thread.join(TestUtils.DEFAULT_MAX_WAIT_MS);
            assertFalse(thread.isAlive());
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
