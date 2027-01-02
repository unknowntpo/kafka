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

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;

/**
 * One or several consumers of a group in one process, each with its own application thread.
 *   Screen run bootstrap topic group endMillis   prints the same lines as Bench, and those below
 * Options as for Bench, and
 *   bench.consumers   consumers in this process
 *   bench.start       epoch millis: from then on the records arrive at bench.rate, the same number for each partition
 *   bench.window      from,to in epoch millis: the latencies in it are counted
 *   bench.pause       pause partitions that are ahead, see below; default false
 *   bench.live        true: a producer writes the topic during the run, see below
 *   bench.client      a file with more properties for the consumers
 *   bench.decodedLimit   the most bytes of decoded records that wait, in place of the 32 MiB of the consumer. It is set in
 *                     its private field, because there is no option for it
 *   bench.phases      "steady half stop recover rounds", seconds, from the start of the window
 *
 * The records are in the topic before the run. Record k of a partition "arrives" at start + k / rate, whatever the
 * consumers do, and no consumer takes more than has arrived for its partitions together: the application thread sleeps.
 * One partition may be ahead of its arrivals while another one is behind, because a consumer takes a response of each in
 * turn. A real partition would have no more records then. With bench.pause a partition more than LEAD ahead is paused
 * until it is less ahead. That is not the default: at a low rate one response is more than LEAD, so partitions are paused
 * many times a second, which no usual application does. The latency of a record is the time from its arrival to the end of
 * its work. It has no part for writing a record or for waiting at the broker.
 *
* With bench.live a producer writes at the rate during the run, and the topic has LogAppendTime. No partition can be ahead of its
 * arrivals then, and nothing sleeps. The latency of a record is the time from its append at the broker, in whole
 * milliseconds, to the end of its work. So it has a part for waiting at the broker, but none for the producer. There is no line O.
 *
 *   L millis n0 n1 ...    ten times a second: the records of each partition done since the start, -1 if it is not here
 *   F millis phase done received raw decodedRecords decodedBytes oldestMillis rss heap undecoded oldestUndecodedMillis
 *     application network decoder0 decoder1 ...
 *                         also ten times a second: records done and bytes received from the broker so far; bytes of the
 *                         responses that are not used up, decoded or not; records and bytes that are decoded but not
 *                         handed out; the age of the oldest response that is not used up; the part of raw that no
 *                         decoder thread has finished, and the age of its oldest response; and the CPU time so far, in
 *                         microseconds, of all application threads, all network threads, and each decoder thread
 *   M millis gap assigned revoked lost
 *                         once a second: the longest time between two calls of poll() that ended in this second, in
 *                         milliseconds, and how often partitions were assigned, revoked and lost since the start
 *   H count p50 p99 max   latency in microseconds
 *   B n0 n1 ...           the same latencies, how many in each step of Latencies
 *   O n0 n1 ...           the same for the latency in order: record n that a consumer does, from any partition, against
 *                         start + n / rate. The latency of a record also grows when the consumer takes the partitions in
 *                         another order than the records arrived. This one grows only if the consumer is late as a whole.
 *   G records             with bench.live: records that were deleted before the consumer came to them
 *   P pauses              how often a partition was paused
 */
public class Screen {
    static final double RATE = Double.parseDouble(System.getProperty("bench.rate", "0")) * 1048576;      // bytes a second of this process
    static final int CONSUMERS = Integer.getInteger("bench.consumers", 1), GROUP = 16;
    static final long LEAD = 200_000_000;          // several responses of a partition, if the rate is not low: see "P"
    static final boolean PAUSE = Boolean.getBoolean("bench.pause");
    static final boolean LIVE = Boolean.getBoolean("bench.live");
    static final long NANOS_0 = System.nanoTime(), MILLIS_0 = System.currentTimeMillis();
    static final long[] WINDOW = Arrays.stream(System.getProperty("bench.window", "0,0").split(",")).mapToLong(x -> nanos(Long.parseLong(x))).toArray();
    static final double[] PHASES = System.getProperty("bench.phases") == null ? null
            : Arrays.stream(System.getProperty("bench.phases").split(" ")).mapToDouble(Double::parseDouble).toArray();
    static final Map<Integer, String> EXPECTED = new HashMap<>();
    static final Reader[] READERS = new Reader[CONSUMERS];
    static final java.util.concurrent.atomic.AtomicLong polls = new java.util.concurrent.atomic.AtomicLong(), pollParts = new java.util.concurrent.atomic.AtomicLong();
    static final java.util.concurrent.atomic.AtomicLong longestGap = new java.util.concurrent.atomic.AtomicLong();
    static final java.util.concurrent.atomic.AtomicInteger assignments = new java.util.concurrent.atomic.AtomicInteger(),
            revocations = new java.util.concurrent.atomic.AtomicInteger(), losses = new java.util.concurrent.atomic.AtomicInteger();
    static volatile boolean ended;
    static int total;

    static long nanos(long millis) { return NANOS_0 + (millis - MILLIS_0) * 1_000_000; }

    static final class Partition {
        final TopicPartition tp;
        final long end;
        long next, count, checksum;       // of this pass over the partition
        boolean fromStart, paused;
        long passes;                      // since the schedule started
        long arrivals;                    // records done since the schedule started
        volatile long done = -1;          // the same, for the sampler
        Partition(TopicPartition tp, long end) { this.tp = tp; this.end = LIVE ? Long.MAX_VALUE : Bench.beforeTail(end); }
        void start(long offset) { next = offset; count = 0; checksum = 0; fromStart = offset == 0; }
    }

    static final class Latencies {
        final long[] counts = new long[64 * 40];          // 64 steps for each doubling, so 1.6% exact
        long max;
        static int slot(long us) {
            if (us < 64) return (int) us;
            int shift = 57 - Long.numberOfLeadingZeros(us);
            return Math.min(64 * 40 - 1, 64 * shift + (int) (us >>> shift));
        }
        static long value(int slot) { return slot < 128 ? slot : (long) (64 + slot % 64) << (slot / 64 - 1); }
        void add(long us) { counts[slot(us)]++; max = Math.max(max, us); }
    }

    static final class Reader {
        final KafkaConsumer<byte[], Object> c;
        final String topic;
        final long end;
        final Latencies latencies = new Latencies(), inOrder = new Latencies();
        Partition[] partitions;
        final List<Partition> mine = new ArrayList<>();
        final Partition[] waitingFor = new Partition[GROUP];
        final long[] arrival = new long[GROUP];
        int waiting;
        long pauses, gaps;
        final Bench.Work work = new Bench.Work();
        int pausedNow;
        long records, bytes, errors, passes, badPasses, slept, scheduled, start = System.nanoTime();
        boolean measured;
        double perPartition;              // records a nanosecond
        int phase = -1;
        double phaseRecords;
        long phaseStart;
        volatile long[] published = new long[6];
        volatile int assigned;
        volatile long assignedMillis;

        Reader(KafkaConsumer<byte[], Object> c, String topic, long end) { this.c = c; this.topic = topic; this.end = end; }

        void restart(long now) {
            start = now;
            scheduled = 0;
            if (LIVE) return;                 // the producer has the schedule, and an offset is the number of a record
            for (Partition p : mine) { p.arrivals = 0; p.done = 0; }
        }

        void run() throws Exception {
            List<TopicPartition> tps = c.partitionsFor(topic).stream().map(i -> new TopicPartition(topic, i.partition())).collect(Collectors.toList());
            partitions = new Partition[tps.size()];
            c.endOffsets(tps).forEach((tp, e) -> partitions[tp.partition()] = new Partition(tp, e));
            total = tps.size();
            c.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override public void onPartitionsRevoked(Collection<TopicPartition> gone) {
                    revocations.incrementAndGet();
                    remove(gone);
                }
                // The group went on without this consumer.
                @Override public void onPartitionsLost(Collection<TopicPartition> gone) {
                    losses.incrementAndGet();
                    remove(gone);
                }
                void remove(Collection<TopicPartition> gone) {
                    for (TopicPartition tp : gone) { mine.remove(partitions[tp.partition()]); partitions[tp.partition()].done = -1; }
                    changed();
                }
                @Override public void onPartitionsAssigned(Collection<TopicPartition> added) {
                    assignments.incrementAndGet();
                    for (TopicPartition tp : added) {
                        Partition p = partitions[tp.partition()];
                        // Of a consumer that had it before: position() would wait here for the end of this callback.
                        var committed = LIVE ? c.committed(Set.of(tp)).get(tp) : null;
                        p.start(LIVE ? committed == null ? 0 : committed.offset() : p.end / partitions.length * tp.partition());
                        if (p.paused) { p.paused = false; pausedNow--; }
                        if (LIVE) p.done = p.arrivals = p.next;
                        c.seek(tp, p.next);
                        mine.add(p);
                    }
                    changed();
                }
                void changed() { assigned = mine.size(); assignedMillis = System.currentTimeMillis(); restart(System.nanoTime()); }
            });
            long polledAt = System.nanoTime();
            long scheduleStart = nanos(Long.getLong("bench.start", MILLIS_0));
            while (System.nanoTime() < end) {
                if (!measured && System.nanoTime() >= scheduleStart) { restart(scheduleStart); measured = true; }
                if (phase() == 2) {                                                    // the application is stuck
                    long before = System.nanoTime();
                    Thread.sleep(5);
                    slept += System.nanoTime() - before;
                    published = new long[] {records, bytes, errors, passes, badPasses, slept};
                    continue;
                }
                long now = System.nanoTime();
                longestGap.accumulateAndGet(now - polledAt, Math::max);
                polledAt = now;
                var polled = c.poll(Duration.ofMillis(pausedNow > 0 ? 10 : 200));
                if (!polled.isEmpty()) { polls.incrementAndGet(); pollParts.addAndGet(polled.partitions().size()); }
                for (ConsumerRecord<byte[], Object> r : polled) {
                    Partition p = partitions[r.partition()];
                    if (p.next >= p.end) continue;                                     // the rest of this poll is after the end
                    if (LIVE && r.offset() > p.next) gaps += r.offset() - p.next;
                    else if (r.offset() != p.next) { errors++; p.fromStart = false; }
                    if (!LIVE && perPartition == 0 && RATE > 0) perPartition = RATE / 1e9 / r.serializedValueSize() / (total / (double) share());
                    p.next = r.offset() + 1;
                    p.count++;
                    p.checksum = p.checksum * 31 + work.on(r) + r.offset();
                    records++;
                    bytes += r.serializedValueSize();
                    waitingFor[waiting] = p;
                    if (LIVE) { arrival[waiting++] = nanos(r.timestamp()); p.arrivals = p.next; } else arrival[waiting++] = p.arrivals++;
                    if (waiting == GROUP) finish();
                }
                finish();
                for (Partition p : mine) {
                    if (p.next < p.end) continue;
                    if (p.fromStart && !EXPECTED.isEmpty()) {
                        passes++;
                        if (!Bench.right(p.count, p.checksum, EXPECTED.get(p.tp.partition()))) badPasses++;
                    }
                    // A consumer takes one response of each partition in turn. If every pass began at 0, a partition whose
                    // pass needs one response more than the others would always be the slow one. The place is another one
                    // for each pass, but the same in every cell. Before the schedule starts whole passes are checked.
                    long from = measured ? Math.floorMod(Bench.mix(p.tp.partition(), ++p.passes), Math.min(8192, p.end)) : 0;
                    p.start(from);
                    c.seek(p.tp, from);
                }
                if (PAUSE && perPartition > 0) holdBack();
                published = new long[] {records, bytes, errors, passes, badPasses, slept};
            }
        }

        void holdBack() {
            long now = System.nanoTime() - start;
            for (Partition p : mine) {
                double ahead = p.arrivals / perPartition - now;
                if (!p.paused && ahead > LEAD) { c.pause(List.of(p.tp)); p.paused = true; pauses++; pausedNow++; }
                else if (p.paused && ahead <= LEAD / 2) { c.resume(List.of(p.tp)); p.paused = false; pausedNow--; }
            }
        }

        /** How many processes share the partitions: bench.rate is the part of this one. */
        static int share() { return Integer.getInteger("bench.processes", 1); }

        /** The last few records are done. Then waits until the next ones have arrived. */
        void finish() throws InterruptedException {
            if (waiting == 0) return;
            long now = System.nanoTime();
            for (int i = 0; i < waiting; i++) {
                waitingFor[i].done = waitingFor[i].arrivals;
                if (LIVE && now >= WINDOW[0] && now < WINDOW[1]) latencies.add(Math.max(0, now - arrival[i]) / 1000);
                if (perPartition > 0 && measured && now >= WINDOW[0] && now < WINDOW[1]) {
                    latencies.add(Math.max(0, now - start - (long) (arrival[i] / perPartition)) / 1000);
                    inOrder.add(Math.max(0, now - start - (long) ((scheduled + i) / (perPartition * mine.size()))) / 1000);
                }
            }
            scheduled += waiting;
            waiting = 0;
            if (perPartition == 0) return;
            double rate = perPartition * mine.size();
            long wait = (long) (scheduled / rate) - (now - start);
            if (phase() == 1) wait = Math.max(wait, (long) ((scheduled - phaseRecords) / (rate / 2)) - (now - phaseStart));
            if (wait > 0) {
                Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                slept += System.nanoTime() - now;
            }
        }

        /** 0 steady, 1 half the rate, 2 stopped, 3 as fast as it can until it has caught up. */
        int phase() {
            if (PHASES == null) return 0;
            int now = phaseAt(System.nanoTime());
            if (now != phase) { phase = now; phaseStart = System.nanoTime(); phaseRecords = scheduled; }
            return now;
        }
    }

    static int phaseAt(long now) {
        if (PHASES == null) return 0;
        double at = (now - WINDOW[0]) / 1e9, round = PHASES[0] + PHASES[1] + PHASES[2] + PHASES[3];
        if (at < 0 || at >= round * PHASES[4]) return 0;
        at %= round;
        for (int i = 0; i < 4; i++) { if (at < PHASES[i]) return i; at -= PHASES[i]; }
        return 0;
    }

    public static void main(String[] a) throws Exception {
        for (String line : Files.readAllLines(Path.of(System.getProperty("bench.expect"))))
            if (line.startsWith("p")) EXPECTED.put(Integer.parseInt(line.substring(1, line.indexOf(' '))), line.substring(line.indexOf(' ') + 1));
        System.out.println("CODE " + Class.forName(System.getProperty("bench.class")).getProtectionDomain().getCodeSource().getLocation().getPath()
                + " " + Runtime.getRuntime().availableProcessors());
        System.out.println("BORN " + ManagementFactory.getRuntimeMXBean().getStartTime());      // where the clock of the GC log begins
        Thread[] threads = new Thread[CONSUMERS];
        for (int i = 0; i < CONSUMERS; i++) {
            Properties p = new Properties();
            p.put("bootstrap.servers", a[1]);
            p.put("group.id", a[3]);
            p.put("group.protocol", "consumer");
            p.put("auto.offset.reset", "earliest");
            p.put("enable.auto.commit", "true");          // every 5 seconds, the default: the broker does this work for users too
            p.put("metrics.sample.window.ms", "1000");    // for Bench.longestFetch()
            p.put("receive.buffer.bytes", System.getProperty("bench.receiveBuffer", "-1"));
            p.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            p.put("value.deserializer", Bench.DESERIALIZER);
            Bench.addClientFile(p);
            KafkaConsumer<byte[], Object> c = new KafkaConsumer<>(p);
            if (Long.getLong("bench.decodedLimit") != null) setDecodedLimit(c, Long.getLong("bench.decodedLimit"));
            Reader r = READERS[i] = new Reader(c, a[2], nanos(Long.parseLong(a[4])));
            threads[i] = new Thread(() -> {
                try (r.c) { r.run(); } catch (Throwable t) { t.printStackTrace(); System.exit(3); }
            }, "app");
        }
        for (Thread t : threads) t.start();
        Thread sampler = new Thread(Screen::sample, "ticker");
        sampler.setDaemon(true);
        sampler.start();
        for (Thread t : threads) t.join();
        ended = true;
        sampler.join(1000);
        long[] counts = new long[64 * 40], inOrder = new long[64 * 40], sum = new long[6];
        long max = 0;
        for (Reader r : READERS) {
            for (int i = 0; i < counts.length; i++) { counts[i] += r.latencies.counts[i]; inOrder[i] += r.inOrder.counts[i]; }
            for (int i = 0; i < sum.length; i++) sum[i] += r.published[i];
            max = Math.max(max, r.latencies.max);
        }
        long n = Arrays.stream(counts).sum();
        System.out.println("H " + n + " " + quantile(counts, n, 0.5) + " " + quantile(counts, n, 0.99) + " " + max);
        System.out.println("B " + Arrays.stream(counts).mapToObj(Long::toString).collect(Collectors.joining(" ")));
        System.out.println("O " + Arrays.stream(inOrder).mapToObj(Long::toString).collect(Collectors.joining(" ")));
        System.out.println("G " + Arrays.stream(READERS).mapToLong(r -> r.gaps).sum());
        System.out.println("P " + Arrays.stream(READERS).mapToLong(r -> r.pauses).sum());
        System.out.println(Bench.Work.line(Arrays.stream(READERS).map(r -> r.work).toArray(Bench.Work[]::new)));
        System.out.println(Timed.line());
        System.out.println("THREADS " + decoders + " 0");
        System.out.println("Q " + polls + " " + pollParts + " " + sum[0]);
        System.out.println("DONE " + sum[2] + " " + sum[3] + " " + sum[4]);
    }

    static void setDecodedLimit(KafkaConsumer<?, ?> c, long bytes) throws ReflectiveOperationException {
        Object decoded = Bench.field(Bench.field(Bench.field(Bench.field(c, "delegate"), "fetchBuffer"), "limit"), "decoded");
        var limit = decoded.getClass().getDeclaredField("limit");
        limit.setAccessible(true);
        limit.set(decoded, bytes);
        if ((long) Bench.field(decoded, "limit") != bytes) throw new IllegalStateException("the limit was not set");
    }

    static long quantile(long[] counts, long n, double q) {
        long seen = 0;
        for (int i = 0; i < counts.length; i++) if ((seen += counts[i]) >= q * n && seen > 0) return Latencies.value(i);
        return 0;
    }

    static volatile int decoders;

    /** Ten times a second a line L, and F if there are phases. Once a second the line T of Bench. */
    static void sample() {
        IdentityHashMap<Object, Long> seen = new IdentityHashMap<>();
        long next = System.currentTimeMillis() / 1000 * 1000 + 1000, rawSum = 0, rawMax = 0;
        int samples = 0;
        try {
            while (!ended) {
                Thread.sleep(Math.max(1, next - System.currentTimeMillis()));
                long now = System.currentTimeMillis();
                long[] waits = new long[6];
                boolean known = true;
                IdentityHashMap<Object, Long> still = new IdentityHashMap<>();
                StringBuilder line = new StringBuilder("L ").append(now);
                long[] done = new long[Math.max(total, 1)];
                Arrays.fill(done, -1);
                for (Reader r : READERS) {
                    known &= waits(r.c, now, seen, still, waits);
                    if (r.partitions != null) for (Partition p : r.partitions) if (p != null && p.done >= 0) done[p.tp.partition()] = p.done;
                }
                seen = still;
                for (long d : done) line.append(' ').append(d);
                System.out.println(line);
                rawSum += waits[0];
                rawMax = known && rawMax >= 0 ? Math.max(rawMax, waits[0]) : -1;            // once unknown, the whole second is
                samples++;
                System.out.println("F " + now + " " + phaseAt(nanos(now)) + " " + Arrays.stream(READERS).mapToLong(r -> r.published[0]).sum()
                        + " " + metric("incoming-byte-total", "consumer-metrics") + " " + waits[0] + " " + waits[1] + " " + waits[2] + " " + waits[3]
                        + " " + Long.parseLong(Files.readString(Path.of("/proc/self/statm")).split(" ")[1]) * 4096
                        + " " + ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed()
                        + " " + waits[4] + " " + waits[5] + cpuTimes());
                if (now % 1000 < 100) {
                    long records = 0, bytes = 0, slept = 0, last = 0;
                    int assigned = 0;
                    for (Reader r : READERS) {
                        records += r.published[0]; bytes += r.published[1]; slept += r.published[5];
                        assigned += r.assigned; last = Math.max(last, r.assignedMillis);
                    }
                    decoders = Math.max(decoders, Bench.threads("consumer-fetch-decoder-"));
                    System.out.println("T " + now + " " + records + " " + bytes + " " + assigned + " " + last + " " + metric("fetch-total", "consumer-fetch-manager-metrics")
                            + " " + Bench.heapPeak() + " " + rawSum / samples + " " + rawMax + " " + slept / 1_000_000
                            + " " + Arrays.stream(READERS).mapToLong(r -> Bench.longestFetch(r.c)).max().getAsLong());
                    System.out.println("M " + now + " " + longestGap.getAndSet(0) / 1_000_000 + " " + assignments + " " + revocations + " " + losses);
                    System.out.println(Bench.counts(now, Arrays.stream(READERS).map(r -> r.c).collect(Collectors.toList())));
                    rawSum = rawMax = samples = 0;
                }
                System.out.flush();
                next += 100;
            }
        } catch (Exception e) {
            System.out.println("TICKER " + e);
        }
    }

    static final Map<Long, Integer> THREADS = new HashMap<>();                 // id -> place in CPU_NANOS, sampler only
    static final Map<Long, Long> LAST_NANOS = new HashMap<>();
    static long[] cpuNanos = new long[2];                                       // application, network, one for each decoder
    static int samplesOfThreads;

    /** The threads are looked up twice a second. A decoder thread that is idle for a second ends; a new one takes its place. */
    static String cpuTimes() {
        var bean = ManagementFactory.getThreadMXBean();
        if (samplesOfThreads++ % 5 == 0) {
            Thread[] all = new Thread[Thread.activeCount() + 16];
            int n = Thread.enumerate(all);
            Map<Long, String> alive = new HashMap<>();
            for (int i = 0; i < n; i++) alive.put(all[i].getId(), all[i].getName());
            THREADS.keySet().retainAll(alive.keySet());
            LAST_NANOS.keySet().retainAll(alive.keySet());
            alive.forEach((id, name) -> {
                if (THREADS.containsKey(id)) return;
                if (name.equals("app")) THREADS.put(id, 0);
                else if (name.startsWith("consumer_background")) THREADS.put(id, 1);
                else if (name.startsWith("consumer-fetch-decoder-")) {
                    int place = 2;
                    while (THREADS.containsValue(place)) place++;
                    THREADS.put(id, place);
                    if (place >= cpuNanos.length) cpuNanos = Arrays.copyOf(cpuNanos, place + 1);
                }
            });
        }
        THREADS.forEach((id, place) -> {
            long nanos = bean.getThreadCpuTime(id);
            if (nanos < 0) return;                                               // it has ended
            cpuNanos[place] += nanos - LAST_NANOS.getOrDefault(id, 0L);
            LAST_NANOS.put(id, nanos);
        });
        StringBuilder out = new StringBuilder();
        for (long nanos : cpuNanos) out.append(' ').append(nanos / 1000);
        return out.toString();
    }

    static long metric(String name, String group) {
        long sum = 0;
        for (Reader r : READERS)
            for (var m : r.c.metrics().entrySet())
                if (m.getKey().name().equals(name) && m.getKey().group().equals(group) && m.getKey().tags().size() == 1)
                    sum += ((Number) m.getValue().metricValue()).longValue();
        return sum;
    }

    /**
     * Adds to waits: the bytes of the responses that are not used up, as they came; the records and the bytes that are
     * decoded but not handed out; the age of the oldest response, exact to one sample; and the bytes and the oldest age
     * of those that no decoder thread has finished. All from private fields, false if a version has others. The sampler does not stop the consumer, so one number may be a little older than the next.
     */
    static boolean waits(KafkaConsumer<byte[], Object> c, long now, IdentityHashMap<Object, Long> seen, IdentityHashMap<Object, Long> still, long[] waits) {
        try {
            Object buffer = Bench.field(Bench.field(c, "delegate"), "fetchBuffer"), current = Bench.field(buffer, "nextInLineFetch");
            List<Object> all = new ArrayList<>();
            for (Object fetch : (Iterable<?>) Bench.field(buffer, "completedFetches")) if (fetch != current) all.add(fetch);
            if (current != null && !(boolean) Bench.field(current, "isConsumed")) all.add(current);
            for (Object fetch : all) {
                waits[0] += Bench.size(fetch);
                Long since = seen.getOrDefault(fetch, now);
                still.put(fetch, since);
                waits[3] = Math.max(waits[3], now - since);
                if (!decoderDone(fetch)) {
                    waits[4] += Bench.size(fetch);
                    waits[5] = Math.max(waits[5], now - since);
                }
                Collection<?> decoded;                                           // of records, or of pages of records
                int[] bytes;
                int position;
                int records;
                try {
                    decoded = (Collection<?>) Bench.field(fetch, "predecoded");
                    records = decoded == null ? 0 : decoded instanceof List ? decoded.size() : (int) Bench.field(fetch, "predecodedCount");
                    bytes = (int[]) Bench.field(fetch, "predecodedBytes");
                    position = (int) Bench.field(fetch, "predecodedPos");
                } catch (NoSuchFieldException e) { continue; }                   // the old version decodes nothing ahead
                if (decoded == null || bytes == null || records <= position) continue;
                waits[1] += records - position;
                waits[2] += bytes[records - 1] - (position == 0 ? 0 : bytes[position - 1]);
            }
            return true;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return false;
        }
    }

    /**
     * CompletedFetch.owner is DONE (2) after a decoder thread. One that stopped before the end, because too much was decoded
     * already, does not count: the application thread decodes the rest, so all bytes of the response count as not decoded. The old version has no such
     * field: nothing decodes ahead.
     */
    static boolean decoderDone(Object fetch) throws ReflectiveOperationException {
        try {
            return ((Number) Bench.field(fetch, "owner")).intValue() == 2 && (boolean) Bench.field(fetch, "exhausted");
        } catch (NoSuchFieldException e) {
            return false;
        }
    }
}
