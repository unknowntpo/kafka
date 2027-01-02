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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

/**
 * Counters port fromMillis toMillis [topic whose end offsets are read at both times]
 * What a broker did between two times, from its own metrics, as one line of JSON. Runs without a class path.
 * The times of a request are whole milliseconds in the broker, so a mean below 1 says little. p99 is from a sample of
 * the broker that also has older requests: it is only a hint.
 */
public class Counters {
    static final String[] REQUESTS = {"FetchConsumer", "Metadata", "ConsumerGroupHeartbeat", "OffsetCommit"};
    static final String[] SUMS = {"RequestBytes", "RequestQueueTimeMs", "LocalTimeMs", "ResponseQueueTimeMs", "ResponseSendTimeMs", "TotalTimeMs"};

    public static void main(String[] a) throws Exception {
        long from = Long.parseLong(a[1]), to = Long.parseLong(a[2]);
        try (var connector = JMXConnectorFactory.connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:" + a[0] + "/jmxrmi"))) {
            MBeanServerConnection broker = connector.getMBeanServerConnection();
            String topic = a.length > 3 ? a[3] : null;                   // of a producer that writes during the run
            read(broker);                                                // the first time is slow
            if (topic != null) endOffsets(broker, topic);
            Thread.sleep(Math.max(0, from - System.currentTimeMillis()));
            Map<String, Double> before = read(broker);
            String written = topic == null ? null : endOffsets(broker, topic);
            double most = connections(broker);
            while (System.currentTimeMillis() < to) {
                Thread.sleep(Math.max(0, Math.min(1000, to - System.currentTimeMillis())));
                most = Math.max(most, connections(broker));
            }
            Map<String, Double> after = read(broker);
            List<String> out = new ArrayList<>();
            if (topic != null) out.add("\"end_offsets\": [" + written + ", " + endOffsets(broker, topic) + "]");
            after.forEach((k, v) -> out.add("\"" + k + "\": " + (k.endsWith(".p99") ? v : v - before.getOrDefault(k, 0.0))));
            out.add("\"connections.max\": " + most);
            System.out.println("{" + String.join(", ", out) + "}");
        }
    }

    static double number(MBeanServerConnection broker, ObjectName name, String attribute) throws Exception {
        double v = ((Number) broker.getAttribute(name, attribute)).doubleValue();
        return Double.isNaN(v) ? 0 : v;
    }

    /** What the broker has of each partition: {"millis": when, "offsets": {partition: offset}}. */
    static String endOffsets(MBeanServerConnection broker, String topic) throws Exception {
        long before = System.currentTimeMillis();
        List<String> found = new ArrayList<>();
        for (ObjectName n : broker.queryNames(new ObjectName("kafka.log:type=Log,name=LogEndOffset,topic=" + topic + ",partition=*"), null))
            found.add("\"" + n.getKeyProperty("partition") + "\": " + (long) number(broker, n, "Value"));
        return "{\"millis\": " + (before + System.currentTimeMillis()) / 2 + ", \"offsets\": {" + String.join(", ", found) + "}}";
    }

    /** Of clients only: the controller has a listener of its own. */
    static double connections(MBeanServerConnection broker) throws Exception {
        double sum = 0;
        for (ObjectName n : broker.queryNames(new ObjectName("kafka.server:type=socket-server-metrics,*"), null))
            if (n.getKeyProperty("networkProcessor") != null && "PLAINTEXT".equals(n.getKeyProperty("listener")) && n.getKeyPropertyList().size() == 3)
                sum += number(broker, n, "connection-count");
        return sum;
    }

    static Map<String, Double> read(MBeanServerConnection broker) throws Exception {
        Map<String, Double> found = new TreeMap<>();
        for (String request : REQUESTS) {
            double count = 0;
            for (ObjectName n : broker.queryNames(new ObjectName("kafka.network:type=RequestMetrics,name=RequestsPerSec,request=" + request + ",*"), null))
                count += number(broker, n, "Count");
            found.put(request + ".count", count);
            for (String sum : SUMS) {
                ObjectName n = new ObjectName("kafka.network:type=RequestMetrics,name=" + sum + ",request=" + request);
                found.put(request + "." + sum, broker.isRegistered(n) ? number(broker, n, "Mean") * number(broker, n, "Count") : 0);
                if (sum.equals("RequestQueueTimeMs")) found.put(request + "." + sum + ".p99", broker.isRegistered(n) ? number(broker, n, "99thPercentile") : 0);
            }
        }
        for (String[] m : new String[][] {{"BytesOut", "kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec"},
            // Fetches that were answered only because fetch.max.wait.ms was over: there was nothing new to read.
            {"FetchesWaitedToTheEnd", "kafka.server:type=DelayedFetchMetrics,name=ExpiresPerSec,fetcherType=consumer"},
            {"FetchSessionEvictions", "kafka.server:type=FetchSessionCache,name=IncrementalFetchSessionEvictionsPerSec,*"}}) {
            double sum = 0;
            for (ObjectName n : broker.queryNames(new ObjectName(m[1]), null)) sum += number(broker, n, "Count");
            found.put(m[0], sum);
        }
        return found;
    }
}
