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
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * Members bootstrap topic group first count groupSize threads
 * Consumers that read nothing: they join their group, send heartbeats, and pause all partitions that they get. This process
 * has the consumers first to first + count - 1 of all processes, and consumer i is in the group group-(i / groupSize).
 * Each thread calls poll() of its consumers in turn. With the line "leave" on the standard input every tenth consumer
 * leaves its group, and with "end" the process ends at once.
 *
 *   A millis consumers partitions idle     ten times a second: consumers that were created and have not left, partitions that
 *                                          all of them have, and consumers that have none
 */
public class Members {
    static volatile boolean leave;

    static final class Member {
        final boolean leaves;
        KafkaConsumer<byte[], byte[]> c;
        volatile int partitions;
        volatile boolean here;
        Member(boolean leaves) { this.leaves = leaves; }
    }

    public static void main(String[] a) throws Exception {
        int first = Integer.parseInt(a[3]), count = Integer.parseInt(a[4]), groupSize = Integer.parseInt(a[5]), threads = Integer.parseInt(a[6]);
        List<Member> all = new ArrayList<>();
        for (int i = 0; i < count; i++) all.add(new Member((first + i) % 10 == 0));
        for (int t = 0; t < threads; t++) {
            int mine = t;
            Thread thread = new Thread(() -> {
                try {
                    for (int i = mine; i < count; i += threads) {
                        join(all.get(i), a[0], a[1], a[2] + "-" + (first + i) / groupSize);
                        if (i % 16 < threads) pollAll(all, mine, threads);      // those that are there must not wait for the others
                    }
                    while (true) { pollAll(all, mine, threads); Thread.sleep(200); }
                } catch (Throwable e) { e.printStackTrace(); System.exit(3); }
            }, "members-" + t);
            thread.setDaemon(true);
            thread.start();
        }
        Thread sampler = new Thread(() -> {
            try {
                for (; ; Thread.sleep(100)) {
                    int here = 0, partitions = 0, idle = 0;
                    for (Member m : all) if (m.here) { here++; partitions += m.partitions; if (m.partitions == 0) idle++; }
                    System.out.println("A " + System.currentTimeMillis() + " " + here + " " + partitions + " " + idle);
                }
            } catch (InterruptedException e) { System.exit(3); }
        }, "sampler");
        sampler.setDaemon(true);
        sampler.start();
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
        for (String line; (line = in.readLine()) != null && !line.equals("end");) if (line.equals("leave")) leave = true;
        System.out.flush();
        Runtime.getRuntime().halt(0);
    }

    static void join(Member m, String bootstrap, String topic, String group) {
        Map<String, Object> p = new HashMap<>();
        p.put("bootstrap.servers", bootstrap);
        p.put("group.id", group);
        p.put("group.protocol", "consumer");
        p.put("auto.offset.reset", "earliest");
        p.put("enable.auto.commit", "false");
        p.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        KafkaConsumer<byte[], byte[]> c = m.c = new KafkaConsumer<>(p);
        c.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(Collection<TopicPartition> gone) { m.partitions -= gone.size(); }
            @Override public void onPartitionsAssigned(Collection<TopicPartition> added) { c.pause(added); m.partitions += added.size(); }
        });
        m.here = true;
    }

    static void pollAll(List<Member> all, int mine, int threads) {
        for (int i = mine; i < all.size(); i += threads) {
            Member m = all.get(i);
            if (!m.here) continue;
            if (leave && m.leaves) {
                m.here = false;
                m.c.close(Duration.ofSeconds(5));
            } else {
                m.c.poll(Duration.ZERO);
            }
        }
    }
}
