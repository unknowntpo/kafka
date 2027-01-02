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
import java.nio.ByteBuffer;

import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

/** Takes the time of one call of 64. Only one thread may call it, which the consumer has to ensure: a second one is an error. */
abstract class Timed<T> implements Deserializer<T> {
    static final java.util.concurrent.atomic.LongAdder SAMPLES = new java.util.concurrent.atomic.LongAdder(), NANOS = new java.util.concurrent.atomic.LongAdder();
    static final boolean PER_THREAD = Boolean.getBoolean("c3x.deserializerPerThread");
    private Thread caller;
    private long calls;

    @Override
    public T deserialize(String topic, Headers headers, ByteBuffer data) {
        if (caller != Thread.currentThread()) {
            if (caller != null) throw new IllegalStateException("called by " + caller + " and " + Thread.currentThread());
            caller = Thread.currentThread();
            if (!(PER_THREAD && caller.getName().startsWith("consumer-fetch-decoder")) && !caller.getName().equals("app") && !caller.getName().equals("main")) throw new IllegalStateException("called by " + caller);
        }
        if ((calls++ & 63) != 0) return Deserializer.super.deserialize(topic, headers, data);
        long start = System.nanoTime();
        T value = Deserializer.super.deserialize(topic, headers, data);
        NANOS.add(System.nanoTime() - start);
        SAMPLES.increment();
        return value;
    }

    static String line() { return "DS " + SAMPLES + " " + NANOS; }
}
