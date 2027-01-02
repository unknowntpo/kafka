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
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLongArray;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * LiveLoad bootstrap topic partitions MiBperSecond valueSize codec variety startMillis endMillis producers
 * Writes the values of Load at a fixed rate while consumers read them, the same number to each partition. Record k of a
 * partition is due at start + k / rate. A producer that is late sends what is due at once, so the rate is held on average.
 *
 * MiBperSecond can change: 100x90,300x120,100x180 is 100 for 90 seconds, then 300 for 120 seconds, then 100.
 * -Dbench.client=a file with more properties for the producers.
 *
 *   S millis {due sent acknowledged}...    ten times a second, the records of each producer
 */
public class LiveLoad {
    /** The records of one partition that are due after so many milliseconds: {until, records a millisecond} of each step. */
    static long due(double[][] steps, long millis) {
        double due = 0, from = 0;
        for (double[] step : steps) {
            due += Math.max(0, Math.min(millis, step[0]) - from) * step[1];
            from = step[0];
        }
        return (long) due;
    }

    static double[][] steps(String rates, double recordsPerMiB) {
        String[] parts = rates.split(",");
        double[][] steps = new double[parts.length][];
        double until = 0;
        for (int i = 0; i < parts.length; i++) {
            String[] part = parts[i].split("x");
            until = part.length > 1 ? until + Double.parseDouble(part[1]) * 1000 : Double.MAX_VALUE;
            steps[i] = new double[] {until, Double.parseDouble(part[0]) * recordsPerMiB / 1000};
        }
        return steps;
    }

    public static void main(String[] a) throws Exception {
        int partitions = Integer.parseInt(a[2]), size = Integer.parseInt(a[4]), producers = Math.min(partitions, Integer.parseInt(a[9]));
        double[][] steps = steps(a[3], 1048576.0 / size / partitions);
        byte[][] pool = Load.values(size, Double.parseDouble(a[6]));
        long start = Long.parseLong(a[7]), end = Long.parseLong(a[8]);
        AtomicLongArray sentBy = new AtomicLongArray(producers), acknowledgedBy = new AtomicLongArray(producers);
        int chunk = Math.max(1, Load.BATCH / size);          // one that is late gives each partition a part in turn
        Map<String, Object> p = new HashMap<>();
        p.put("bootstrap.servers", a[0]);
        p.put("compression.type", a[5]);
        p.put("batch.size", Load.BATCH);
        p.put("linger.ms", 5);
        p.put("acks", "1");
        p.put("buffer.memory", 67108864L);
        p.put("enable.idempotence", false);
        p.put("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        p.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        Map<Object, Object> more = new HashMap<>();
        Bench.addClientFile(more);
        more.forEach((k, v) -> p.put((String) k, v));
        Thread[] threads = new Thread[producers];
        for (int i = 0; i < producers; i++) {
            int first = i;
            threads[i] = new Thread(() -> {
                try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
                    long[] sent = new long[partitions];
                    for (int partition = first; partition < partitions; partition += producers) producer.partitionsFor(a[1]);
                    for (long now; (now = System.currentTimeMillis()) < end;) {
                        long due = due(steps, Math.max(0, now - start));
                        boolean late = false;
                        for (int partition = first; partition < partitions; partition += producers) {
                            long from = sent[partition], to = Math.min(due, from + chunk);
                            for (; sent[partition] < to; sent[partition]++)
                                producer.send(new ProducerRecord<>(a[1], partition, null, pool[(int) ((sent[partition] * 7 + partition * 1013L) % Load.POOL)]),
                                        (m, e) -> { if (e == null) acknowledgedBy.incrementAndGet(first); else { e.printStackTrace(); System.exit(4); } });
                            sentBy.addAndGet(first, sent[partition] - from);
                            late |= sent[partition] < due;
                        }
                        if (!late) Thread.sleep(1);
                    }
                } catch (Throwable t) { t.printStackTrace(); System.exit(3); }
            }, "producer-" + i);
            threads[i].start();
        }
        for (long now; (now = System.currentTimeMillis()) < end; Thread.sleep(100)) {
            StringBuilder line = new StringBuilder("S ").append(now);
            for (int i = 0; i < producers; i++) {
                long acknowledged = acknowledgedBy.get(i), sent = sentBy.get(i);
                line.append(' ').append(due(steps, Math.max(0, now - start)) * ((partitions - i + producers - 1) / producers))
                        .append(' ').append(sent).append(' ').append(acknowledged);
            }
            System.out.println(line);
        }
        for (Thread t : threads) t.join();
        System.out.println("DONE");
    }
}
