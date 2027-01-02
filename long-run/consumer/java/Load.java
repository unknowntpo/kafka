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
import java.util.Map;
import java.util.Random;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.CompressionType;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.MemoryRecordsBuilder;

/**
 * Load bootstrap topic partitions records valueSize codec ratio
 * Writes JSON-like text. The variety is chosen so that one 128 KiB batch compresses about ratio times with the codec:
 * above 0 it is the share of random tokens, below 0 there are none and the common words become more common. The values depend on the arguments only. No key and no headers.
 */
public class Load {
    static final int POOL = 16384, BATCH = 131072;

    static byte[][] values(int size, double variety) {
        double skew = 3 + 40 * Math.max(0, -variety);
        Random r = new Random(42);
        String[] words = new String[512];
        for (int i = 0; i < words.length; i++) words[i] = Long.toString(Math.abs(r.nextLong()), 36).substring(0, 3 + r.nextInt(6));
        byte[][] pool = new byte[POOL][];
        for (int i = 0; i < POOL; i++) {
            StringBuilder s = new StringBuilder("{");
            while (s.length() < size) {
                s.append('"').append(words[r.nextInt(24)]).append("\":\"");
                s.append(r.nextDouble() < variety ? Long.toString(Math.abs(r.nextLong()), 36) : words[(int) (512 * Math.pow(r.nextDouble(), skew))]);
                s.append("\",");
            }
            pool[i] = s.substring(0, size).getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        }
        return pool;
    }

    static double ratio(byte[][] pool, Compression codec) {
        int n = Math.min(POOL, BATCH / (pool[0].length + 8));
        long in = 0, out = 0;
        for (int b = 0; b < 8; b++) {
            MemoryRecordsBuilder builder = MemoryRecords.builder(ByteBuffer.allocate(2 * BATCH), codec, TimestampType.CREATE_TIME, 0L);
            for (int i = 0; i < n; i++) { byte[] v = pool[(b * n + i) % POOL]; builder.append(1_800_000_000_000L + i / 100, null, v); in += v.length; }
            out += builder.build().sizeInBytes();
        }
        return (double) in / out;
    }

    public static void main(String[] a) throws Exception {
        int partitions = Integer.parseInt(a[2]), size = Integer.parseInt(a[4]);
        long records = Long.parseLong(a[3]);
        Compression codec = Compression.of(CompressionType.forName(a[5])).build();
        double want = Double.parseDouble(a[6]), low = -1, high = 1, variety = 0.3;
        if (!a[5].equals("none"))
            for (int i = 0; i < 12; i++) { variety = (low + high) / 2; if (ratio(values(size, variety), codec) > want) low = variety; else high = variety; }
        byte[][] pool = values(size, variety);
        System.out.printf("LOAD topic=%s size=%d codec=%s variety=%.3f batchRatio=%.2f%n", a[1], size, a[5], variety, ratio(pool, codec));
        Map<String, Object> p = Map.of("bootstrap.servers", a[0], "compression.type", a[5], "batch.size", BATCH, "linger.ms", 50, "acks", "1",
                "buffer.memory", 268435456L, "enable.idempotence", false,
                "key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer",
                "value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            for (long i = 0; i < records; i++)
                producer.send(new ProducerRecord<>(a[1], (int) (i % partitions), null, pool[(int) ((i / partitions * 7 + i % partitions * 1013) % POOL)]),
                        (m, e) -> { if (e != null) { e.printStackTrace(); System.exit(4); } });
        }
    }
}
