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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.reflect.Field;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.record.internal.BaseRecords;

/**
 * One consumer in one process.
 *   Bench verify bootstrap topic              reads the topic once, prints "p<partition> <count> <checksum>"
 *   Bench run bootstrap topic group endMillis reads until endMillis; a partition starts again when it ends
 * Options: -Dbench.rate=MiB/s (0: no limit), -Dbench.expect=file with the output of verify,
 * -Dbench.class=a class of the version, whose location is printed.
 * Every value is read in full. Every offset must follow the one before it, or the run counts an error. Each time a
 * partition was read from 0 to its end, its checksum is compared with bench.expect.
 */
public class Bench {
    static final double RATE = Double.parseDouble(System.getProperty("bench.rate", "0")) * 1048576 / 1e9;   // bytes per ns
    static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    static final class Partition {
        final TopicPartition tp;
        final long end;
        long next, count, checksum;
        boolean fromStart;
        Partition(TopicPartition tp, long end) { this.tp = tp; this.end = end; }
        void start(long offset) { next = offset; count = 0; checksum = 0; fromStart = offset == 0; }
    }

    static Partition[] partitions;
    static final Map<Integer, String> EXPECTED = new HashMap<>();
    static long records, bytes, errors, passes, badPasses;                              // application thread only
    static volatile long[] published = new long[5];
    static volatile int assigned;
    static volatile long lastAssignmentMillis;
    static volatile int decoderThreads, connectionThreads;                              // the most in any second

    /** The work of the application: it reads all bytes of the value. */
    static long hash(byte[] value) {
        long h = value.length;
        int i = 0, end = value.length;
        for (; i + 8 <= end; i += 8) h = mix(h, (long) LONGS.get(value, i));
        for (; i < end; i++) h = mix(h, value[i]);
        return h;
    }

    static long mix(long h, long v) {
        h = (h ^ v) * 0x9E3779B97F4A7C15L;
        return h ^ (h >>> 29);
    }

    static void read(KafkaConsumer<byte[], byte[]> c) {
        for (ConsumerRecord<byte[], byte[]> r : c.poll(Duration.ofMillis(200))) {
            Partition p = partitions[r.partition()];
            if (r.offset() != p.next) { errors++; p.fromStart = false; }
            p.next = r.offset() + 1;
            p.count++;
            p.checksum = p.checksum * 31 + hash(r.value()) + r.offset();
            records++;
            bytes += r.value().length;
        }
    }

    public static void main(String[] a) throws Exception {
        Thread app = new Thread(() -> {
            try { run(a); } catch (Throwable t) { t.printStackTrace(); System.exit(3); }
        }, "app");
        app.start();
        app.join();
    }

    static void run(String[] a) throws Exception {
        boolean verify = a[0].equals("verify");
        String topic = a[2];
        Properties p = new Properties();
        p.put("bootstrap.servers", a[1]);
        p.put("group.id", verify ? "verify-" + System.nanoTime() : a[3]);
        p.put("group.protocol", "consumer");
        p.put("auto.offset.reset", "earliest");
        p.put("enable.auto.commit", "false");
        p.put("receive.buffer.bytes", "-1");
        p.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        p.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        String expect = System.getProperty("bench.expect");
        if (expect != null)
            for (String line : Files.readAllLines(Path.of(expect)))
                if (line.startsWith("p")) EXPECTED.put(Integer.parseInt(line.substring(1, line.indexOf(' '))), line.substring(line.indexOf(' ') + 1));
        // which code runs, and on how many CPUs
        System.out.println("CODE " + Class.forName(System.getProperty("bench.class")).getProtectionDomain().getCodeSource().getLocation().getPath()
                + " " + Runtime.getRuntime().availableProcessors());
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(p)) {
            List<PartitionInfo> infos = c.partitionsFor(topic);
            partitions = new Partition[infos.size()];
            List<TopicPartition> tps = new ArrayList<>();
            infos.forEach(i -> tps.add(new TopicPartition(topic, i.partition())));
            c.endOffsets(tps).forEach((tp, end) -> partitions[tp.partition()] = new Partition(tp, end));
            if (verify) verify(c, tps); else loop(c, topic, Long.parseLong(a[4]));
        }
    }

    static void verify(KafkaConsumer<byte[], byte[]> c, List<TopicPartition> tps) {
        c.assign(tps);
        c.seekToBeginning(tps);
        for (Partition p : partitions) p.start(0);
        while (Arrays.stream(partitions).anyMatch(p -> p.next < p.end)) read(c);
        for (Partition p : partitions) System.out.println("p" + p.tp.partition() + " " + p.count + " " + Long.toHexString(p.checksum));
        System.out.println("TOTAL records=" + records + " bytes=" + bytes + " errors=" + errors);
        if (errors > 0) throw new IllegalStateException(errors + " offsets were not contiguous");
    }

    static void loop(KafkaConsumer<byte[], byte[]> c, String topic, long endMillis) throws Exception {
        c.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override public void onPartitionsRevoked(Collection<TopicPartition> revoked) { changed(); }
            @Override public void onPartitionsAssigned(Collection<TopicPartition> added) {
                // each partition starts at another depth, so that they do not all end at the same time
                for (TopicPartition tp : added) {
                    Partition p = partitions[tp.partition()];
                    p.start(p.end / partitions.length * tp.partition());
                    c.seek(tp, p.next);
                }
                changed();
            }
            void changed() { assigned = c.assignment().size(); lastAssignmentMillis = System.currentTimeMillis(); }
        });
        Thread ticker = new Thread(() -> tick(c), "ticker");
        ticker.setDaemon(true);
        ticker.start();
        long paceStart = System.nanoTime(), paceBytes = 0;
        while (System.currentTimeMillis() < endMillis) {
            read(c);
            for (TopicPartition tp : c.assignment()) {
                Partition p = partitions[tp.partition()];
                if (p.next < p.end) continue;
                if (p.fromStart && !EXPECTED.isEmpty()) {
                    passes++;
                    if (!(p.count + " " + Long.toHexString(p.checksum)).equals(EXPECTED.get(tp.partition()))) badPasses++;
                }
                p.start(0);
                c.seek(tp, 0);
            }
            published = new long[] {records, bytes, errors, passes, badPasses};
            if (RATE > 0) {
                long ahead = (long) ((bytes - paceBytes) / RATE) - (System.nanoTime() - paceStart);
                if (ahead > 0) Thread.sleep(ahead / 1_000_000, (int) (ahead % 1_000_000));
                else if (ahead < -200_000_000L) { paceStart = System.nanoTime(); paceBytes = bytes; }   // no burst to catch up
            }
        }
        System.out.println("THREADS " + decoderThreads + " " + connectionThreads);
        System.out.println("DONE " + errors + " " + passes + " " + badPasses);
    }

    /**
     * Once a second: "T millis records bytes assigned lastAssignmentMillis fetches heapPeak bufferedMean bufferedMax".
     * The first ones are cumulative, the last three are about this second.
     */
    static void tick(KafkaConsumer<byte[], byte[]> c) {
        try {
            while (true) {
                long sum = 0, max = 0, samples = 0, end = (System.currentTimeMillis() / 1000 + 1) * 1000;
                for (long now; (now = System.currentTimeMillis()) < end; samples++) {
                    long buffered = buffered(c);
                    sum += buffered;
                    max = buffered < 0 ? -1 : Math.max(max, buffered);
                    Thread.sleep(Math.min(100, end - now));
                }
                decoderThreads = Math.max(decoderThreads, threads("consumer-fetch-decoder-"));
                connectionThreads = Math.max(connectionThreads, threads("consumer-fetch-connection-"));
                long[] v = published;
                System.out.println("T " + System.currentTimeMillis() + " " + v[0] + " " + v[1] + " " + assigned + " " + lastAssignmentMillis + " " + fetches(c)
                        + " " + heapPeak() + " " + sum / Math.max(1, samples) + " " + max);
                System.out.flush();
            }
        } catch (InterruptedException | RuntimeException e) {
            System.out.println("TICKER " + e);
        }
    }

    static int threads(String prefix) {
        Thread[] all = new Thread[Thread.activeCount() + 16];
        int found = 0;
        for (int i = Thread.enumerate(all) - 1; i >= 0; i--) if (all[i].getName().startsWith(prefix)) found++;
        return found;
    }

    /** The parts of the heap need not have their peaks at the same time, so this is an upper limit. */
    static long heapPeak() {
        long peak = 0;
        for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans())
            if (pool.getType() == MemoryType.HEAP) { peak += pool.getPeakUsage().getUsed(); pool.resetPeakUsage(); }
        return peak;
    }

    /**
     * Bytes of the responses, as they came from the broker, that wait in the consumer or are being read. No metric has
     * this, so it is read from private fields; -1 if a version has others. Records that a version has already decoded
     * are not counted.
     */
    static long buffered(KafkaConsumer<byte[], byte[]> c) {
        try {
            Object buffer = field(field(c, "delegate"), "fetchBuffer"), current = field(buffer, "nextInLineFetch");
            long bytes = current == null || (boolean) field(current, "isConsumed") ? 0 : size(current);
            for (Object waiting : (Iterable<?>) field(buffer, "completedFetches")) if (waiting != current) bytes += size(waiting);
            return bytes;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return -1;
        }
    }

    static long size(Object fetch) throws ReflectiveOperationException {
        BaseRecords records = ((FetchResponseData.PartitionData) field(fetch, "partitionData")).records();
        return records == null ? 0 : records.sizeInBytes();
    }

    static Object field(Object owner, String name) throws ReflectiveOperationException {
        Field f = owner.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(owner);
    }

    static long fetches(KafkaConsumer<byte[], byte[]> c) {
        for (var m : c.metrics().entrySet())
            if (m.getKey().name().equals("fetch-total") && m.getKey().group().equals("consumer-fetch-manager-metrics") && m.getKey().tags().size() == 1)
                return ((Number) m.getValue().metricValue()).longValue();
        return 0;
    }
}
