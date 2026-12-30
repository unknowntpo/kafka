# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import re
from statistics import median

from ducktape.mark import matrix
from ducktape.mark.resource import cluster
from ducktape.tests.test import Test

from kafkatest.services.kafka import KafkaService, quorum
from kafkatest.services.performance import ConsumerPerformanceService, ProducerPerformanceService

TOPIC = "socket-buffer"
RECORD_SIZE = 1000
SS_LOG = "/tmp/socket-buffer-ss"
# socket.send.buffer.bytes of the broker, receive.buffer.bytes of the consumer
CONFIGS = {"A": (102400, 65536), "B": (102400, -1), "C": (-1, -1)}


def faster(rates):
    """Is C faster than A? Fixed before the first measurement. rates: {(config, delay in ms): [MiB/s of each round]}"""
    return (all(min(rates["C", d]) > max(rates["A", d]) for d in (1, 10))
            and median(rates["C", 0]) >= 0.95 * median(rates["A", 0]))


def broker_gain(rates, delay):
    """Is the median of C at least twice the median of B?"""
    return median(rates["C", delay]) >= 2 * median(rates["B", delay])


def change_broker(rates):
    """Is the default of the broker worth a change too? Otherwise only the consumer changes. Fixed before the first measurement."""
    return all(broker_gain(rates, d) for d in (1, 10))


def table(rates, marks):
    lines = ["delay ms | config | median MiB/s | min | max | / A | / B"]
    for d in sorted({d for _, d in rates}):
        for c in CONFIGS:
            r, m = rates[c, d], median(rates[c, d])
            notes = ["C / B >= 2: %s" % ("yes" if broker_gain(rates, d) else "no")] if c == "C" and d in (1, 10) else []
            lines.append("%d | %s | %.1f | %.1f | %.1f | %.2f | %.2f%s" % (
                d, c, m, min(r), max(r), m / median(rates["A", d]), m / median(rates["B", d]), " " + "; ".join(notes + marks.get((c, d), []))))
    return lines


class SocketBufferTest(Test):
    """
    A measurement: does one consumer read faster when the socket buffers are left to the operating system (-1)?
    The delay is added to the packets that the consumer sends, so requests and ACKs are late and the data is not.
    """

    def __init__(self, test_context):
        super(SocketBufferTest, self).__init__(test_context)
        self.kafka = KafkaService(test_context, num_nodes=1, zk=None, topics={TOPIC: {"partitions": 12, "replication-factor": 1}})

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_smoke(self, metadata_quorum):
        """Only shows that every step works. The numbers mean nothing."""
        return self.measure(rounds=1, mib={0: 300, 1: 300, 10: 50})

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_throughput(self, metadata_quorum):
        # All data stays in the page cache of the broker, which counts against the 8 GiB of its container.
        # The slowest cell, A with 10 ms, needs about 5 minutes for its 1 GiB, the fastest ones only some seconds.
        return self.measure(rounds=3, mib={0: 5120, 1: 5120, 10: 1024})

    def measure(self, rounds, mib):
        self.kafka.start()
        self.broker = self.kafka.nodes[0]
        producer = ProducerPerformanceService(self.test_context, 1, self.kafka, TOPIC, self.records(max(mib.values())),
                                              RECORD_SIZE, -1, settings={"acks": 1, "batch.size": 65536})
        producer.run()
        producer.free()
        rates, marks, configs, delays = {}, {}, list(CONFIGS), list(mib)
        for r in range(rounds):
            for config in configs[r % 3:] + configs[:r % 3]:
                self.kafka.server_prop_overrides = [["socket.send.buffer.bytes", str(CONFIGS[config][0])]]
                self.kafka.restart_node(self.broker)
                for delay in delays[r % 3:] + delays[:r % 3]:
                    rate, mark = self.read(r, config, delay, self.records(mib[delay]))
                    rates.setdefault((config, delay), []).append(rate)
                    if mark:
                        marks.setdefault((config, delay), []).append(mark)
        lines = table(rates, marks)
        self.logger.info("\n".join(lines))
        system = self.output(self.broker, "uname -r; sysctl net.ipv4.tcp_rmem net.ipv4.tcp_wmem net.core.rmem_max net.core.wmem_max 2>&1")
        return {"table": lines, "faster": faster(rates), "change_broker": change_broker(rates), "system": system.splitlines()}

    @staticmethod
    def records(mib):
        return mib * 2 ** 20 // RECORD_SIZE

    @staticmethod
    def output(node, command):
        return node.account.ssh_output(command, combine_stderr=False).decode().strip()

    def memory_events(self, *nodes):
        """How often the kernel throttled sockets or killed a process because of the memory limit of the containers."""
        found = [dict(line.split() for line in self.output(n, "cat /sys/fs/cgroup/memory.events || true").splitlines()) for n in nodes]
        return {k: sum(int(f[k]) for f in found) if all(k in f for f in found) else None for k in ("sock_throttled", "oom_kill")}

    def read(self, r, config, delay, records):
        """One run with a new consumer. Returns MiB/s without the time to join the group, and a remark for the table."""
        send, receive = CONFIGS[config]
        consumer = ConsumerPerformanceService(self.test_context, 1, self.kafka, TOPIC, records, settings={"group.protocol": "consumer"})
        consumer.socket_buffer_size = receive
        consumer.group = "%s-%d-%d" % (config, delay, r)
        node = consumer.nodes[0]
        address = {n: self.output(n, "hostname -I").split()[0] for n in (node, self.broker)}
        device = re.search(r" dev (\S+)", self.output(node, "ip -o route get " + address[self.broker])).group(1)
        node.account.ssh("sudo tc qdisc del dev %s root" % device, allow_fail=True)
        if delay:
            node.account.ssh("sudo tc qdisc add dev %s root netem delay %dms limit 100000" % (device, delay))
        for n, peer, port in ((node, self.broker, "dport"), (self.broker, node, "sport")):
            n.account.ssh("nohup sh -c 'while sleep 0.2; do ss -tinmHO dst %s and %s = :9092; done' > %s 2>&1 < /dev/null & echo $! > %s.pid"
                          % (address[peer], port, SS_LOG, SS_LOG))
        before = self.memory_events(node, self.broker)
        try:
            consumer.run()
        finally:
            for n in (node, self.broker):
                n.account.ssh("kill $(cat %s.pid)" % SS_LOG, allow_fail=True)
            node.account.ssh("sudo tc qdisc del dev %s root" % device, allow_fail=True)
        after = self.memory_events(node, self.broker)

        errors = self.output(node, "grep -hE 'ERROR|Exception|WARNING: Exiting' %s %s || true" % (consumer.STDOUT_CAPTURE, consumer.STDERR_CAPTURE))
        last = self.output(node, "tail -1 " + consumer.STDOUT_CAPTURE).split(",")
        assert not errors and int(last[4]) >= records, "the consumer failed: %s %s" % (last, errors)
        client, server = self.output(node, "cat " + SS_LOG), self.output(self.broker, "cat " + SS_LOG)
        receive_buffer = max(int(x) for x in re.findall(r"\brb(\d+)", client))
        send_buffers = {int(x) for x in re.findall(r"\btb(\d+)", server)}
        rtt = min(float(x) for x in re.findall(r"\bminrtt:([\d.]+)", server))
        rate = float(last[8])
        self.logger.info("%s %d ms: %.1f MiB/s, rtt %.2f ms, consumer rb up to %d, broker tb up to %d, memory events %s -> %s" % (
            config, delay, rate, rtt, receive_buffer, max(send_buffers), before, after))
        # Linux doubles a size that is set, and then the size stays. A size that is not set starts at another one or grows.
        assert (receive_buffer == 2 * receive) if receive > 0 else (receive_buffer > 131072), "receive buffer %d" % receive_buffer
        assert (send_buffers == {2 * send}) == (send > 0), "send buffers %s" % send_buffers
        assert not delay or 0.8 * delay <= rtt <= 1.2 * delay + 0.5, "rtt %.2f ms instead of %d ms" % (rtt, delay)
        consumer.free()
        return rate, ", ".join("%s %s" % (k, "unknown" if v is None or before[k] is None else v - before[k])
                               for k, v in after.items() if v is None or v != before[k])
