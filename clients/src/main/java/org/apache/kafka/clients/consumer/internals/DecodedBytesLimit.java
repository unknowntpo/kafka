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

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Limits the bytes of the records that the decoder threads of one consumer have decoded and that {@code poll()} has
 * not taken yet. A decoder reserves the bytes of a record before it creates the record, so all decoder threads
 * together never exceed the limit. The size of a record is its size in the uncompressed batch.
 */
final class DecodedBytesLimit {

    private final long limit;
    private final AtomicLong reserved = new AtomicLong();
    private final AtomicInteger waiters = new AtomicInteger();
    private final Lock lock = new ReentrantLock();
    private final Condition roomFreed = lock.newCondition();
    private final FetchBufferStats stats;

    /**
     * @param limit the most bytes that are reserved at once. With 0 or less there is no limit.
     */
    DecodedBytesLimit(long limit) {
        this(limit, new FetchBufferStats());
    }

    DecodedBytesLimit(long limit, FetchBufferStats stats) {
        this.limit = limit > 0 ? limit : Long.MAX_VALUE;
        this.stats = stats;
    }

    /**
     * Waits until at least half of the limit is free. A decoder calls this before it takes a fetch. With less room it
     * would leave most of the fetch to the application thread. It must not own a fetch while it waits, because the
     * application thread may need that fetch to make room.
     */
    void awaitRoom() throws InterruptedException {
        if (hasRoom())
            return;
        long start = System.nanoTime();
        lock.lockInterruptibly();
        waiters.incrementAndGet();
        try {
            while (!hasRoom())
                roomFreed.await();
        } finally {
            waiters.decrementAndGet();
            lock.unlock();
            stats.decoderWaitCount.incrementAndGet();
            stats.decoderWaitNanos.addAndGet(System.nanoTime() - start);
        }
    }

    /** Whether at least half of the limit is free. */
    boolean hasRoom() {
        return reserved.get() <= limit / 2;
    }

    /**
     * @return false if the bytes do not fit into the limit; then nothing is reserved
     */
    boolean tryReserve(long bytes) {
        long current = reserved.get();
        while (bytes <= limit - current) {
            if (reserved.compareAndSet(current, current + bytes))
                return true;
            current = reserved.get();
        }
        return false;
    }

    void release(long bytes) {
        if (bytes == 0)
            return;
        reserved.addAndGet(-bytes);
        // A waiter is counted before it checks for room, so either it sees the room or it is woken up here.
        if (waiters.get() > 0 && hasRoom()) {
            lock.lock();
            try {
                roomFreed.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    // Visible for testing
    long reserved() {
        return reserved.get();
    }
}
