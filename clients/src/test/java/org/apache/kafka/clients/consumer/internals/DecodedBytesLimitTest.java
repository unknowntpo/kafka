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

import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DecodedBytesLimitTest {

    private static final long WAIT_MS = 30_000;

    @Test
    public void testReserveFailsOnlyWhenTheBytesDoNotFit() {
        DecodedBytesLimit limit = new DecodedBytesLimit(100);
        assertTrue(limit.tryReserve(60));
        assertFalse(limit.tryReserve(41));
        assertTrue(limit.tryReserve(40));
        limit.release(100);
        assertEquals(0, limit.reserved());
        assertFalse(limit.tryReserve(101));
    }

    @Test
    public void testZeroMeansNoLimit() {
        DecodedBytesLimit limit = new DecodedBytesLimit(0);
        assertTrue(limit.tryReserve(Long.MAX_VALUE / 4));
        assertTrue(limit.tryReserve(Long.MAX_VALUE / 4));
    }

    /** Several decoders reserve at the same time. What they hold together never exceeds the limit. */
    @Test
    public void testDecodersTogetherStayWithinTheLimit() throws Exception {
        DecodedBytesLimit limit = new DecodedBytesLimit(100);
        AtomicLong held = new AtomicLong();
        AtomicLong mostHeld = new AtomicLong();
        Runnable decoder = () -> {
            for (int i = 0; i < 100_000; i++) {
                if (limit.tryReserve(30)) {
                    mostHeld.accumulateAndGet(held.addAndGet(30), Math::max);
                    held.addAndGet(-30);
                    limit.release(30);
                }
            }
        };
        ExecutorService decoders = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> running = new ArrayList<>();
            for (int i = 0; i < 4; i++)
                running.add(decoders.submit(decoder));
            for (Future<?> future : running)
                future.get(WAIT_MS, TimeUnit.MILLISECONDS);
        } finally {
            decoders.shutdownNow();
        }
        assertTrue(mostHeld.get() <= 100, mostHeld.get() + " bytes were held at once");
        assertEquals(0, limit.reserved());
    }

    @Test
    public void testWaitEndsWhenHalfOfTheLimitIsFree() throws Exception {
        DecodedBytesLimit limit = new DecodedBytesLimit(100);
        assertTrue(limit.tryReserve(100));
        Thread waitingDecoder = startWaitingDecoder(limit);

        limit.release(49);
        assertEquals(Thread.State.WAITING, waitingDecoder.getState());
        limit.release(1);

        waitingDecoder.join(WAIT_MS);
        assertFalse(waitingDecoder.isAlive());
    }

    @Test
    public void testInterruptEndsTheWait() throws Exception {
        DecodedBytesLimit limit = new DecodedBytesLimit(100);
        assertTrue(limit.tryReserve(100));
        Thread waitingDecoder = startWaitingDecoder(limit);

        waitingDecoder.interrupt();

        waitingDecoder.join(WAIT_MS);
        assertFalse(waitingDecoder.isAlive());
    }

    private static Thread startWaitingDecoder(DecodedBytesLimit limit) throws InterruptedException {
        Thread decoder = new Thread(() -> {
            try {
                limit.awaitRoom();
            } catch (InterruptedException e) {
                // the test interrupted the wait
            }
        });
        decoder.setDaemon(true);
        decoder.start();
        TestUtils.waitForCondition(() -> decoder.getState() == Thread.State.WAITING, WAIT_MS, "the decoder should wait");
        return decoder;
    }
}
