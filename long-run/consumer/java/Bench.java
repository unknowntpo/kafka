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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.record.internal.BaseRecords;

/**
 * One consumer in one process.
 *   Bench verify bootstrap topic              reads the topic once, prints "p<partition> <count> <checksum>"
 *   Bench run bootstrap topic group endMillis reads until endMillis; a partition starts again when it ends
 * Options: -Dbench.rate=MiB/s (0: no limit), -Dbench.expect=file with the output of verify,
 * -Dbench.class=a class of the version, whose location is printed.
 * -Dbench.work=true: the application reads each record once, see read(). Without it nothing reads the records, so the
 * test sees missing and doubled ones but no wrong bytes. -Dbench.size=bytes of every value.
 * -Dbench.receiveBuffer: receive.buffer.bytes of the consumer, -1 without it: the kernel decides.
 * Every offset must follow the one before it, or the run counts an error. Each time a
 * partition was read from 0 to its end, its checksum is compared with bench.expect.
 *
 * The end is bench.tail records before the last one of the partition. A fetch waits at the broker for fetch.max.wait.ms,
 * 500 ms, if all the partitions in it have been read to the last record, and the consumer can send no other one to it. That
 * is likely with few partitions, or if the others have data that waits in the consumer. An application that follows a topic
 * does not jump back at its end, so these waits would be the test's own. The consumer reads ahead less than bench.tail.
 */
public class Bench {
    static final double RATE = Double.parseDouble(System.getProperty("bench.rate", "0")) * 1048576 / 1e9;   // bytes per ns
    static final String DESERIALIZER = System.getProperty("bench.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
    static final boolean WORK = Boolean.getBoolean("bench.work");
    /** The application thread parses the bytes that it got, as FieldsDeserializer does. */
    static final boolean PARSE = Boolean.getBoolean("bench.parse");
    static final int SIZE = Integer.getInteger("bench.size", 0);
    /** How often the application also takes the SHA-256 of each value, after reading it: an application that computes a lot. */
    static final int HEAVY = Integer.getInteger("bench.heavy", 0);
    static final Work WORK_DONE = new Work();
    static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    static final class Partition {
        final TopicPartition tp;
        final long end;
        long next, count, checksum;
        boolean fromStart;
        Partition(TopicPartition tp, long end) { this.tp = tp; this.end = beforeTail(end); }
        void start(long offset) { next = offset; count = 0; checksum = 0; fromStart = offset == 0; }
    }

    static Partition[] partitions;
    static final Map<Integer, String> EXPECTED = new HashMap<>();
    static long records, bytes, errors, passes, badPasses;                              // application thread only
    static long sleptNanos;                                                             // to keep to the rate, also application thread
    static volatile long[] published = new long[6];
    static volatile int assigned;
    static volatile long lastAssignmentMillis;
    static volatile int decoderThreads, connectionThreads;                              // the most in any second

    /** Reads all bytes of the value, eight at a time: to see that no record is wrong or missing. */
    static long hash(byte[] value) {
        long h = value.length;
        int i = 0, end = value.length;
        for (; i + 8 <= end; i += 8) h = mix(h, (long) LONGS.get(value, i));
        for (; i < end; i++) h = mix(h, value[i]);
        return h;
    }

    /**
     * The work of the application: it takes the key, the headers and the value from the record and reads every byte of them
     * once. The value must have the length and the first byte that all values have. Returns the hash of all of them, which
     * for a record without key and headers is that of its value. A pass over a partition is compared with this.
     */
    static long read(ConsumerRecord<byte[], Object> r) {
        if (r.value() instanceof FieldsDeserializer.Fields) return ((FieldsDeserializer.Fields) r.value()).check();
        if (PARSE) return FieldsDeserializer.parse((byte[]) r.value()).check();
        byte[] value = (byte[]) r.value();
        if (SIZE > 0 && value.length != SIZE || value[0] != '{') throw new IllegalStateException("wrong value at " + r.topic() + "-" + r.partition() + " " + r.offset());
        long hash = hash(value);
        if (r.key() != null) hash = mix(hash, hash(r.key()));
        for (Header h : r.headers()) hash = mix(hash + h.key().length(), h.value() == null ? 0 : hash(h.value()));
        return hash;
    }

    /** Whether a pass over a partition had what the topic holds. If nothing read the values only the number of records counts. */
    static boolean right(long count, long checksum, String expected) {
        return WORK ? expected.equals(count + " " + Long.toHexString(checksum)) : expected.startsWith(count + " ");
    }

    /** What an application thread does with each record. The time of one record of 64 is taken. */
    static final class Work {
        long records, samples, nanos;
        final MessageDigest sha = sha();
        byte[] last = new byte[32];

        /** Returns the hash of the record, 0 without the work. */
        long on(ConsumerRecord<byte[], Object> r) {
            if (!WORK) return 0;
            if ((records++ & 63) != 0) return readAndCompute(r);
            long start = System.nanoTime(), hash = readAndCompute(r);
            nanos += System.nanoTime() - start;
            samples++;
            return hash;
        }

        /** Each digest begins with the one before it, and the last one is printed, so none of them can be left out. */
        long readAndCompute(ConsumerRecord<byte[], Object> r) {
            long hash = read(r);
            for (int i = 0; i < HEAVY; i++) {
                sha.update(last);
                last = sha.digest((byte[]) r.value());
            }
            return hash;
        }

        static MessageDigest sha() {
            try { return MessageDigest.getInstance("SHA-256"); } catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
        }

        /** "W samples nanos clockNanos": the time of all samples, and that of one look at the clock, which is in each. */
        static String line(Work... all) {
            long samples = 0, nanos = 0, start = System.nanoTime(), last = start;
            for (int i = 0; i < 1_000_000; i++) last = System.nanoTime();
            for (Work w : all) { samples += w.samples; nanos += w.nanos; if (HEAVY > 0) System.out.println("SHA " + Arrays.toString(w.last)); }
            return "W " + samples + " " + nanos + " " + (last - start) / 1_000_000;
        }
    }

    /** Adds the properties of the file bench.client, if there is one, to those of a client: for example what TLS needs. */
    static void addClientFile(Map<Object, Object> to) throws java.io.IOException {
        if (System.getProperty("bench.client") == null) return;
        Properties more = new Properties();
        try (var in = Files.newBufferedReader(Path.of(System.getProperty("bench.client")))) { more.load(in); }
        to.putAll(more);
    }

    static long beforeTail(long end) {
        long tail = Long.getLong("bench.tail", 0);
        if (end <= tail) throw new IllegalStateException("only " + end + " records in a partition, and the last " + tail + " are not read");
        return end - tail;
    }

    static long mix(long h, long v) {
        h = (h ^ v) * 0x9E3779B97F4A7C15L;
        return h ^ (h >>> 29);
    }

    static void read(KafkaConsumer<byte[], Object> c) {
        for (ConsumerRecord<byte[], Object> r : c.poll(Duration.ofMillis(200))) {
            Partition p = partitions[r.partition()];
            if (p.next >= p.end) continue;                    // the rest of this poll is after the end
            if (r.offset() != p.next) { errors++; p.fromStart = false; }
            p.next = r.offset() + 1;
            p.count++;
            p.checksum = p.checksum * 31 + WORK_DONE.on(r) + r.offset();
            records++;
            bytes += r.serializedValueSize();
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
        p.put("metrics.sample.window.ms", "1000");            // for longestFetch()
        p.put("receive.buffer.bytes", System.getProperty("bench.receiveBuffer", "-1"));
        p.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        p.put("value.deserializer", Bench.DESERIALIZER);
        String expect = System.getProperty("bench.expect");
        if (expect != null)
            for (String line : Files.readAllLines(Path.of(expect)))
                if (line.startsWith("p")) EXPECTED.put(Integer.parseInt(line.substring(1, line.indexOf(' '))), line.substring(line.indexOf(' ') + 1));
        // which code runs, and on how many CPUs
        System.out.println("CODE " + Class.forName(System.getProperty("bench.class")).getProtectionDomain().getCodeSource().getLocation().getPath()
                + " " + Runtime.getRuntime().availableProcessors());
        try (KafkaConsumer<byte[], Object> c = new KafkaConsumer<>(p)) {
            List<PartitionInfo> infos = c.partitionsFor(topic);
            partitions = new Partition[infos.size()];
            List<TopicPartition> tps = new ArrayList<>();
            infos.forEach(i -> tps.add(new TopicPartition(topic, i.partition())));
            c.endOffsets(tps).forEach((tp, end) -> partitions[tp.partition()] = new Partition(tp, end));
            if (verify) verify(c, tps); else loop(c, topic, Long.parseLong(a[4]));
        }
    }

    static void verify(KafkaConsumer<byte[], Object> c, List<TopicPartition> tps) {
        c.assign(tps);
        c.seekToBeginning(tps);
        for (Partition p : partitions) p.start(0);
        while (Arrays.stream(partitions).anyMatch(p -> p.next < p.end)) read(c);
        for (Partition p : partitions) System.out.println("p" + p.tp.partition() + " " + p.count + " " + Long.toHexString(p.checksum));
        System.out.println("TOTAL records=" + records + " bytes=" + bytes + " errors=" + errors);
        if (errors > 0) throw new IllegalStateException(errors + " offsets were not contiguous");
    }

    static void loop(KafkaConsumer<byte[], Object> c, String topic, long endMillis) throws Exception {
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
                    if (!right(p.count, p.checksum, EXPECTED.get(tp.partition()))) badPasses++;
                }
                p.start(0);
                c.seek(tp, 0);
            }
            published = new long[] {records, bytes, errors, passes, badPasses, sleptNanos};
            if (RATE > 0) {
                long ahead = (long) ((bytes - paceBytes) / RATE) - (System.nanoTime() - paceStart);
                if (ahead > 0) {
                    long before = System.nanoTime();
                    Thread.sleep(ahead / 1_000_000, (int) (ahead % 1_000_000));
                    sleptNanos += System.nanoTime() - before;
                } else if (ahead < -200_000_000L) { paceStart = System.nanoTime(); paceBytes = bytes; }   // no burst to catch up
            }
        }
        System.out.println(Work.line(WORK_DONE));
        System.out.println("THREADS " + decoderThreads + " " + connectionThreads);
        System.out.println("DONE " + errors + " " + passes + " " + badPasses);
    }

    /**
     * Once a second: "T millis records bytes assigned lastAssignmentMillis fetches heapPeak bufferedMean bufferedMax sleptMillis
     * longestFetchMillis". heapPeak, the two after it and the last are about this second, the others are cumulative. Then a line of counts().
     */
    static void tick(KafkaConsumer<byte[], Object> c) {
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
                        + " " + heapPeak() + " " + sum / Math.max(1, samples) + " " + max + " " + v[5] / 1_000_000
                        + " " + longestFetch(c));
                System.out.println(counts(System.currentTimeMillis(), List.of(c)));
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
    static long buffered(KafkaConsumer<byte[], Object> c) {
        try {
            Object buffer = field(field(c, "delegate"), "fetchBuffer"), current = field(buffer, "nextInLineFetch");
            long bytes = current == null || (boolean) field(current, "isConsumed") ? 0 : size(current);
            for (Object waiting : (Iterable<?>) field(buffer, "completedFetches")) if (waiting != current) bytes += size(waiting);
            return bytes;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return -1;
        }
    }

    /**
     * "C millis decoderWaits decodedLimit applicationDecodedBytes decoderWaitNanos undeliveredBytes undeliveredPeakBytes",
     * sums over the consumers. The first four are cumulative: how often a decoder thread waited for room for decoded records,
     * decodes that ended early at the limit of decoded bytes, bytes of records that the application thread decoded, and how
     * long all decoder threads waited for that room. The last two are
     * compressed plus decoded bytes that wait in the consumer: now, and the peak since the line before. All -1 if a version
     * does not count them. The peaks of several consumers need not be at the same time, so their sum is an upper limit.
     */
    static String counts(long millis, List<KafkaConsumer<byte[], Object>> consumers) {
        long[] sums = new long[6];
        try {
            for (KafkaConsumer<byte[], Object> c : consumers) {
                Object stats = field(field(field(field(c, "delegate"), "fetchBuffer"), "limit"), "stats");
                String[] names = {"decoderWaitCount", "decodedLimitCount", "applicationDecodedBytes", "decoderWaitNanos", "undeliveredBytes"};
                for (int i = 0; i < names.length; i++) sums[i] += ((AtomicLong) field(stats, names[i])).get();
                var takePeak = stats.getClass().getDeclaredMethod("takeUndeliveredPeakBytes");
                takePeak.setAccessible(true);
                sums[5] += (long) takePeak.invoke(stats);
            }
        } catch (ReflectiveOperationException | RuntimeException e) {
            Arrays.fill(sums, -1);
        }
        StringBuilder line = new StringBuilder("C ").append(millis);
        for (long sum : sums) line.append(' ').append(sum);
        return line.toString();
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

    /** Of the fetches that ended in the last one to two seconds, with metrics.sample.window.ms = 1000. Milliseconds, 0 without a fetch. */
    static long longestFetch(KafkaConsumer<byte[], Object> c) {
        for (var m : c.metrics().entrySet())
            if (m.getKey().name().equals("fetch-latency-max") && m.getKey().group().equals("consumer-fetch-manager-metrics") && m.getKey().tags().size() == 1)
                return Math.max(0, Math.round(Math.min(1e9, (double) m.getValue().metricValue())));
        return -1;
    }

    static long fetches(KafkaConsumer<byte[], Object> c) {
        for (var m : c.metrics().entrySet())
            if (m.getKey().name().equals("fetch-total") && m.getKey().group().equals("consumer-fetch-manager-metrics") && m.getKey().tags().size() == 1)
                return ((Number) m.getValue().metricValue()).longValue();
        return 0;
    }
}
