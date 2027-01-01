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

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Monitorable;
import org.apache.kafka.common.metrics.PluginMetrics;
import org.apache.kafka.common.serialization.Deserializer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class DeserializersTest {

    @BeforeEach
    public void setUp() {
        CloseCountingDeserializer.INSTANCES.clear();
    }

    @Test
    public void testAKeyDeserializerThatCannotBeConfiguredIsClosedOnce() {
        assertFails(UnconfigurableDeserializer.class, CloseCountingDeserializer.class);
        assertEquals(List.of(1), CloseCountingDeserializer.closeCounts());
    }

    @Test
    public void testBothAreClosedOnceIfTheValueDeserializerCannotBeConfigured() {
        assertFails(CloseCountingDeserializer.class, UnconfigurableDeserializer.class);
        assertEquals(List.of(1, 1), CloseCountingDeserializer.closeCounts());
    }

    @Test
    public void testTheKeyDeserializerIsClosedOnceIfTheValueDeserializerCannotBeCreated() {
        assertFails(CloseCountingDeserializer.class, UncreatableDeserializer.class);
        assertEquals(List.of(1), CloseCountingDeserializer.closeCounts());
    }

    @Test
    public void testBothAreClosedOnceIfTheValueDeserializerCannotAddItsMetrics() {
        assertFails(CloseCountingDeserializer.class, FailingMetricsDeserializer.class);
        assertEquals(List.of(1, 1), CloseCountingDeserializer.closeCounts());
    }

    @Test
    public void testTheMetricsOfTheKeyDeserializerAreRemovedIfTheValueDeserializerCannotBeConfigured() {
        try (Metrics metrics = new Metrics()) {
            Set<MetricName> before = Set.copyOf(metrics.metrics().keySet());
            assertThrows(KafkaException.class, () -> new Deserializers<>(
                    config(MetricAddingDeserializer.class, UnconfigurableDeserializer.class), null, null, metrics));
            assertEquals(before, metrics.metrics().keySet());
        }
    }

    @Test
    public void testADeserializerThatTheUserPassedIsNotClosedIfTheOtherOneCannotBeConfigured() {
        CloseCountingDeserializer passed = new CloseCountingDeserializer();
        try (Metrics metrics = new Metrics()) {
            assertThrows(KafkaException.class, () -> new Deserializers<>(
                    config(CloseCountingDeserializer.class, UnconfigurableDeserializer.class), passed, null, metrics));
        }
        assertEquals(0, passed.closed);
    }

    private static void assertFails(Class<?> key, Class<?> value) {
        try (Metrics metrics = new Metrics()) {
            assertThrows(KafkaException.class, () -> new Deserializers<>(config(key, value), null, null, metrics));
        }
    }

    private static ConsumerConfig config(Class<?> key, Class<?> value) {
        return new ConsumerConfig(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9999",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, key.getName(),
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, value.getName()));
    }

    /** Counts the calls of close() of each instance, in the order in which they were created. */
    public static class CloseCountingDeserializer implements Deserializer<byte[]> {
        static final List<CloseCountingDeserializer> INSTANCES = new ArrayList<>();

        int closed;

        public CloseCountingDeserializer() {
            INSTANCES.add(this);
        }

        static List<Integer> closeCounts() {
            List<Integer> counts = new ArrayList<>();
            INSTANCES.forEach(instance -> counts.add(instance.closed));
            return counts;
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            return data;
        }

        @Override
        public void close() {
            closed++;
        }
    }

    public static final class UnconfigurableDeserializer extends CloseCountingDeserializer {
        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            throw new KafkaException("cannot be configured");
        }
    }

    public static final class MetricAddingDeserializer extends CloseCountingDeserializer implements Monitorable {
        @Override
        public void withPluginMetrics(PluginMetrics metrics) {
            metrics.addMetric(metrics.metricName("added-metric", "", new LinkedHashMap<>()), (config, now) -> 1);
        }
    }

    public static final class FailingMetricsDeserializer extends CloseCountingDeserializer implements Monitorable {
        @Override
        public void withPluginMetrics(PluginMetrics metrics) {
            throw new KafkaException("cannot add metrics");
        }
    }

    public static final class UncreatableDeserializer implements Deserializer<byte[]> {
        public UncreatableDeserializer() {
            throw new KafkaException("cannot be created");
        }

        @Override
        public byte[] deserialize(String topic, byte[] data) {
            return data;
        }
    }
}
