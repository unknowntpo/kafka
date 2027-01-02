<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->
# Consumer of this branch against trunk

`full.sh` measures, `trial.sh` only checks that every step works on a small machine. Both need `RESULTS_DIR` and
`DEADLINE` and run in the root of the source tree. They build this branch and trunk, and start one broker of trunk.
`rest.sh` and `trial-rest.sh` do the same without section 1.

1. One new consumer against one trunk consumer. Records of 1 KiB with LZ4, and of 100 bytes without compression.
   The deserializer is `ByteArrayDeserializer` (builtin) or a class that Kafka does not know (custom, with
   `c3x.deserializerPerThread` on). The work is to read every byte (light) or to split the text into fields (parse).
   With builtin and parse the application thread does the parsing.
2. The same traffic for both: how many consumers does each version need? As processes, and in one process.
3. 1, 2 and 4 decoder threads with 1, 4 and 24 partitions.
4. One new consumer for two hours at a fixed rate, while a producer writes.

Every application thread reads every record, and nothing waits except to keep to a rate. The versions take turns in each
round. Every offset is checked, and so is the content of whole partitions at the start of a run.

What to keep in mind:

- Broker and clients share one machine. The broker log is in memory, and there is no real network.
- In sections 1 to 3 the records are in the topic before the consumers start. In section 2 a record "arrives" at a fixed
  time and the application thread sleeps until then, so a fetch nearly always finds data. Consumers that read new records
  as they are written send more and smaller fetches.
- In section 2 the traffic is chosen from what one *new* consumer can do. Without section 1 that number comes from an earlier run.
- Each application thread has a core for itself, and decoder and network threads have cores of their own as long as there
  are enough. `runs.jsonl` has the CPUs of each kind of thread for each measurement.

`next.sh` and `trial-next.sh` run `next.py`, which measures four more things. Its first lines have the times.

- What is in the heap of one new consumer when the deserializer parses, and what makes it smaller.
- CPU, memory and connections of a whole cluster: 3 brokers, a controller and the consumers, at the same traffic. Trunk
  gets as many consumers as it needs, with one partition each. The new version gets one consumer and as few partitions
  as it needs, and in a third arm the partitions of trunk. The logs are on the disk. With TLS only the clients use it.
- The traffic goes to three times as much and back.
- What 1000 and 4000 consumers that only send heartbeats cost the group coordinator.

Results: `summary.md`, `runs.jsonl` (one line for each measurement), `soak.jsonl` (one line for each minute), `more.jsonl`
(one line for each measurement of `next.py`), `raw/`.
