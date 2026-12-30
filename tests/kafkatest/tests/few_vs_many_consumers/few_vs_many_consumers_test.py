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

import fcntl
import json
import math
import os
import random
import statistics
import tempfile
import time
import urllib.request

from ducktape.mark import matrix
from ducktape.mark.resource import cluster
from ducktape.services.service import Service
from ducktape.tests.test import Test

from kafkatest.directory_layout.kafka_path import KafkaPathResolverMixin
from kafkatest.services.kafka import KafkaService, quorum
from kafkatest.tests.few_vs_many_consumers import analysis

# The versions of the client. "patch" is a file in the directory versions, a change of clients/src/main/java of this
# branch; None is the branch as it is. To replace a version, replace its patch. "properties" are -D options of the
# consumers of the version, "properties_by_cpus" more of them for a consumer with that number of CPUs, for example
# {4: {"some.decoder.threads": 2}, 2: {"some.decoder.threads": 1}}. The test also counts the threads that decode.
# new: half as many decoder threads as CPUs, which is also what it does without the option.
# per_connection: one connection for fetches to the broker, whose thread receives and decodes. Its decoder threads are
# not used then, but with 0 of them the thread of the connection would not decode either.
# A version whose patch is not there yet is left out, and the summary says so.
VERSIONS = {
    "old": {"patch": None, "properties": {}, "properties_by_cpus": {}},
    "new": {"patch": "new.patch", "properties": {},
            "properties_by_cpus": {4: {"c3x.decoderThreads": 2}, 2: {"c3x.decoderThreads": 1}}},
    "per_connection": {"patch": "per_connection.patch", "properties_by_cpus": {},
                       "properties": {"c3x.connections": 1, "c3x.decodeOnConnection": "true", "c3x.decoderThreads": 1}},
}

# (version, consumers). The consumers of a cell share the CPUs of the clients equally; 0 is one consumer for each CPU.
# one_new has one connection for fetches to the broker: a version that needs an option for that has it in "properties".
# The test counts these connections, also for one_per_connection, which may have more.
CELLS = {
    "many_old": ("old", 0),
    "many_old_again": ("old", 0),        # the same once more: what differs between these two is noise
    "one_old": ("old", 1),
    "one_new": ("new", 1),
    "one_per_connection": ("per_connection", 1),
    "two_new": ("new", 2),
    "two_per_connection": ("per_connection", 2),
}
BASE, AGAIN = "many_old", "many_old_again"

# bytes of a value, codec, how many times smaller a batch gets, GiB of values. On the disk each is about 3 GiB, so
# that it stays in the page cache: the memory limit of a container counts the page cache too.
DATA = {
    "lz4": (1024, "lz4", 3, 8),
    "zstd": (1024, "zstd", 3, 8),
    "uncompressed": (100, "none", 1, 2.5),
}

# Each of these can be changed with ducktape --globals, for a short trial.
SETTINGS = {
    "fvm_rounds": 5,
    "fvm_control_rounds": 10,
    "fvm_pilots": 3,
    "fvm_warm_seconds": 60,
    "fvm_window_seconds": 30,
    "fvm_target_share": 0.6,             # of the median rate of BASE without a limit
    "fvm_gib": None,                     # instead of the size in DATA
    "fvm_budget_minutes": 80,            # no new round after this time
    "fvm_client_cpus": 4,
    "fvm_partitions": 16,
    "fvm_heap_mib": 4096,                # of all consumers of a cell together, so it is the same in every cell
}

# A test of this module holds this lock while it uses the machine. Its process never releases it.
MACHINE_LOCK = os.path.join(tempfile.gettempdir(), "few-vs-many-consumers.lock")
machine_lock = None


def cpu_list(cpus):
    return ",".join(map(str, cpus))


class BoundKafka(KafkaService):
    """A broker that is bound to some CPUs."""

    __module__ = KafkaService.__module__     # ducktape looks for the templates of a service beside its module

    def __init__(self, context, cpus):
        super(BoundKafka, self).__init__(context, num_nodes=1, zk=None, server_prop_overrides=[
            ["num.network.threads", str(max(3, len(cpus) // 2))],
            ["num.io.threads", str(max(8, len(cpus)))],
            ["log.retention.ms", "-1"],
            ["log.retention.bytes", "-1"]])
        self.cpus = cpus
        self.log_level = "INFO"

    def start_cmd(self, node):
        script = self.path.script("kafka-server-start.sh", node)
        command = super(BoundKafka, self).start_cmd(node)
        assert command.count(script) == 1, command
        return command.replace(script, "KAFKA_HEAP_OPTS='-Xms1g -Xmx1g' taskset -c %s %s" % (cpu_list(self.cpus), script))


class Clients(KafkaPathResolverMixin, Service):
    """The node of the consumers. It also keeps the results, which ducktape collects as logs."""

    ROOT = "/mnt/few_vs_many"
    RESULTS = ROOT + "/results"

    logs = {"results": {"path": RESULTS, "collect_default": True}}

    def __init__(self, context):
        super(Clients, self).__init__(context, num_nodes=1)

    def start_node(self, node):
        node.account.ssh("mkdir -p " + self.RESULTS, allow_fail=False)

    def stop_node(self, node):
        node.account.ssh("pkill -9 -f 'few_vs_many_consumers/on_node[.]py'", allow_fail=True)
        for java_class in ("Bench", "Load"):
            node.account.kill_java_processes(java_class, clean_shutdown=False, allow_fail=True)

    def clean_node(self, node):
        self.stop_node(node)
        node.account.ssh("rm -rf " + self.ROOT, allow_fail=True)


class FewVsManyConsumersTest(Test):
    """
    A measurement, not a test to merge. With the same number of CPUs, what do many consumers with one CPU each cost,
    and what does one consumer with all of them cost, in the version of this branch and in others?

    All versions run in one test on one machine, one after the other, and each round has another order. Different
    machines are never compared: a job is repeated on other machines, and analysis.py tells whether the jobs agree.
    The brokers, the consumers and everything else each have physical cores of their own.

    The rules for runs that do not count and for a machine that is too noisy are in analysis.RULES.
    """

    def __init__(self, test_context):
        super(FewVsManyConsumersTest, self).__init__(test_context)
        self.kafka = self.clients = None
        self.settings = {k: test_context.globals.get(k, v) for k, v in SETTINGS.items()}
        self.runs = []

    # ---- the tests

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_control(self, metadata_quorum):
        """The first job on a new kind of machine: is it quiet enough? Then each other cell once, to see that it works."""
        others = ["one_old", "one_new", "one_per_connection", "two_new", "two_per_connection"]
        return self.measure("control", "lz4", [BASE, AGAIN], self.settings["fvm_control_rounds"], others)

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_compare_lz4(self, metadata_quorum):
        return self.compare("lz4")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_compare_zstd(self, metadata_quorum):
        return self.compare("zstd")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_compare_uncompressed(self, metadata_quorum):
        return self.compare("uncompressed")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_unlimited_lz4(self, metadata_quorum):
        return self.unlimited("lz4")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_unlimited_zstd(self, metadata_quorum):
        return self.unlimited("zstd")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_unlimited_uncompressed(self, metadata_quorum):
        return self.unlimited("uncompressed")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_split_lz4(self, metadata_quorum):
        return self.split("lz4")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_split_zstd(self, metadata_quorum):
        return self.split("zstd")

    @cluster(num_nodes=2)
    @matrix(metadata_quorum=[quorum.combined_kraft])
    def test_split_uncompressed(self, metadata_quorum):
        return self.split("uncompressed")

    def compare(self, data):
        """All cells at the same rate."""
        return self.measure("compare", data, [BASE, AGAIN, "one_old", "one_new", "one_per_connection"], self.settings["fvm_rounds"])

    def unlimited(self, data):
        """The cells of compare, as fast as they can."""
        return self.measure("unlimited", data, [BASE, AGAIN, "one_old", "one_new", "one_per_connection"], self.settings["fvm_rounds"])

    def split(self, data):
        """Two consumers with half of the CPUs each, at the same rate. One job has no time for these cells and those of compare."""
        return self.measure("split", data, [BASE, AGAIN, "one_new", "two_new", "two_per_connection"], self.settings["fvm_rounds"])

    # ---- one job

    def measure(self, kind, data, cells, rounds, once=()):
        started = time.time()
        self.lock_machine()
        here = os.path.dirname(os.path.abspath(__file__))
        versions = {v: d for v, d in VERSIONS.items() if not d["patch"] or os.path.exists(os.path.join(here, "versions", d["patch"]))}
        missing = sorted(c for c in list(cells) + list(once) if CELLS[c][0] not in versions)
        cells, once = [c for c in cells if c not in missing], [c for c in once if c not in missing]
        self.cpus = analysis.cpu_plan(analysis.read_topology(), self.settings["fvm_client_cpus"])
        # Children inherit this. The process that started this one is ducktape itself.
        for pid in (0, os.getppid()):
            try:
                os.sched_setaffinity(pid, self.cpus["rest"])
            except OSError as e:
                self.logger.warning("process %d stays unbound: %s" % (pid, e))
        self.kafka = BoundKafka(self.test_context, self.cpus["broker"])
        self.clients = Clients(self.test_context)
        self.kafka.start()
        self.clients.start()
        self.node, self.broker = self.clients.nodes[0], self.kafka.nodes[0]
        self.broker_pid = self.kafka.pids(self.broker)[0]
        self.topic = "values-" + data

        seed = random.SystemRandom().randrange(2 ** 32)      # another job has another order
        summary = {"job": "%08x" % seed, "kind": kind, "data": data, "settings": self.settings, "cpus": self.cpus,
                   "rules": analysis.RULES, "missing_cells": missing, "machine": self.machine(),
                   "started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(started))}
        self.built = self.on_node(self.node, "build", {
            "home": self.clients.path.home(self.node), "out": Clients.ROOT + "/versions",
            "patches": self.beside("versions"), "versions": versions})
        summary["versions"] = {v: {"sources_sha256": self.built[v]["sources_sha256"], "properties": versions[v]["properties"],
                                   "properties_by_cpus": versions[v]["properties_by_cpus"]} for v in versions}
        summary["load"] = self.load(data)
        self.verify(versions)
        summary["minutes_before_runs"] = (time.time() - started) / 60

        warm_up = self.run_cell(BASE, 0, 0.0) if kind == "unlimited" else None      # of the broker
        pilots = [] if warm_up else [self.run_cell(BASE, 0, 0.0) for _ in range(self.settings["fvm_pilots"])]
        rates = [p["mib_s"] for p in pilots if not p["void"] and not p["errors"]]
        assert rates or warm_up, "no valid run without a limit: %s" % pilots
        target = statistics.median(rates) * self.settings["fvm_target_share"] if rates else 0.0
        summary.update(pilot_mib_s=rates, target_mib_s=target)

        order = list(cells)
        random.Random(seed).shuffle(order)
        longest, done = 0, 0
        for r in range(1, rounds + 1):
            before = time.time()
            if before + longest - started > self.settings["fvm_budget_minutes"] * 60:
                self.logger.warning("no time for round %d" % r)
                break
            # In as many rounds as there are cells, each cell is once in each place.
            shift = (r - 1) % len(order)
            for cell in order[shift:] + order[:shift]:
                if self.run_cell(cell, r, target)["void"]:
                    self.run_cell(cell, r, target)
            longest, done = max(longest, time.time() - before), r
        for cell in once:
            self.run_cell(cell, 0, target)

        summary.update(order=order, rounds_planned=rounds, rounds_done=done, void=analysis.void_counts(self.runs), cells=analysis.medians(self.runs),
                       minutes=(time.time() - started) / 60)
        if kind == "control":
            summary["control"] = analysis.control(self.runs, BASE, AGAIN)
            summary["seen_once"] = {x["cell"]: x["result"] for x in self.runs if x["cell"] in once}
        else:
            pairs = [(c, BASE) for c in cells if c not in (BASE, AGAIN)]
            pairs += [p for p in (("one_new", "one_old"), ("one_per_connection", "one_new"), ("two_new", "one_new"),
                                  ("two_per_connection", "two_new")) if p[0] in cells and p[1] in cells]
            summary["compare"] = analysis.compare(self.runs, pairs, BASE, AGAIN)
            summary["claims"] = analysis.claims(self.runs, kind != "unlimited", BASE, AGAIN)
        self.save("summary.json", json.dumps(summary, indent=1, sort_keys=True) + "\n")
        # Wrong records are no disturbance. Everything is saved before the test fails.
        wrong = [(x["name"], x["result"]["errors"]) for x in self.runs if x["result"]["errors"]]
        assert not wrong, wrong
        return summary

    def lock_machine(self):
        """ducktape may start several tests at the same time. The others wait here, before they start a broker."""
        global machine_lock
        machine_lock = open(MACHINE_LOCK, "w")
        fcntl.flock(machine_lock, fcntl.LOCK_EX)

    def machine(self):
        def read(path):
            try:
                with open(path) as f:
                    return f.read()
            except OSError:
                return ""

        info = {"model": next((x.split(":")[1].strip() for x in read("/proc/cpuinfo").splitlines() if x.startswith("model name")), "unknown"),
                "cpus": os.cpu_count(), "kernel": os.uname().release, "topology": analysis.read_topology(),
                "java": self.node.account.ssh_output("java -version 2>&1 | head -1").decode().strip()}
        if "Google" not in read("/sys/class/dmi/id/product_name"):
            info["gcp"] = "not on GCP"
            return info
        # Only these. The metadata server also knows the project and has tokens.
        info["gcp"] = {}
        for name in ("machine-type", "zone", "scheduling/preemptible", "scheduling/on-host-maintenance", "cpu-platform"):
            info["gcp"][name] = "not readable"
            for host in ("metadata.google.internal", "169.254.169.254"):
                try:
                    request = urllib.request.Request("http://%s/computeMetadata/v1/instance/%s" % (host, name), headers={"Metadata-Flavor": "Google"})
                    with urllib.request.urlopen(request, timeout=2) as response:
                        info["gcp"][name] = response.read().decode().strip().split("/")[-1]
                    break
                except (OSError, ValueError):
                    pass
        return info

    # ---- on the nodes

    def beside(self, name):
        return "%s/tests/kafkatest/tests/few_vs_many_consumers/%s" % (self.clients.path.home(self.node), name)

    def save(self, name, text):
        self.node.account.create_file("%s/%s" % (Clients.RESULTS, name), text)

    def bound(self, command, role="rest"):
        return "taskset -c %s %s" % (cpu_list(self.cpus[role]), command)

    def on_node(self, node, command, spec):
        """Runs a command of on_node.py and returns its result."""
        path = "/tmp/few-vs-many-%s.json" % command
        node.account.create_file(path, json.dumps(spec))
        out = node.account.ssh_output(self.bound("python3 %s %s %s" % (self.beside("on_node.py"), command, path)), combine_stderr=False)
        return json.loads(out.decode())

    def java(self, version, consumer_cpus, options=()):
        d = VERSIONS[version]
        properties = dict(d["properties"], **d["properties_by_cpus"].get(consumer_cpus, {}))
        heap = "%dm" % (self.settings["fvm_heap_mib"] * consumer_cpus // len(self.cpus["clients"]))
        return ["java", "-Xms" + heap, "-Xmx" + heap, "-XX:+UseG1GC",
                "-Dlog4j2.configurationFile=file:%s/config/tools-log4j2.yaml" % self.clients.path.home(self.node),
                "-Dbench.class=" + self.built[version]["class"]] + list(options) + \
               ["-D%s=%s" % p for p in sorted(properties.items())] + ["-cp", self.built[version]["classpath"], "Bench"]

    def load(self, data):
        size, codec, ratio, gib = DATA[data]
        records = int((self.settings["fvm_gib"] or gib) * 2 ** 30 / size)
        partitions = self.settings["fvm_partitions"]
        self.kafka.create_topic({"topic": self.topic, "partitions": partitions, "replication-factor": 1})
        out = self.node.account.ssh_output("java -Xmx2g -cp %s Load %s %s %d %d %d %s %s" % (
            self.built["old"]["classpath"], self.kafka.bootstrap_servers(), self.topic, partitions, records, size, codec, ratio), combine_stderr=False)
        # Written now, the data does not have to be written while something is measured. It stays in the page cache.
        self.broker.account.ssh("sync")
        disk = self.broker.account.ssh_output("cat /mnt/kafka/kafka-data-logs-*/%s-*/*.log | wc -c" % self.topic).decode().strip()
        return {"producer": out.decode().strip(), "value_bytes": records * size, "disk_bytes": int(disk)}

    def verify(self, versions):
        """Every version reads all records once. The counts and the checksums must be those of the old version."""
        expected = None
        for version in sorted(versions, key=lambda v: v != "old"):
            cpus = self.cpus["clients"]
            command = self.java(version, len(cpus)) + ["verify", self.kafka.bootstrap_servers(), self.topic]
            out = self.node.account.ssh_output(self.bound(" ".join(command), "clients"), combine_stderr=False).decode().splitlines()
            result = [x for x in out if x.startswith(("p", "TOTAL"))]
            assert out[0].split()[1] == self.built[version]["classes"], out[0]
            assert len(result) == self.settings["fvm_partitions"] + 1, out
            if expected is None:
                expected = result
                self.node.account.create_file(Clients.ROOT + "/expected", "\n".join(result) + "\n")
            assert result == expected, "%s reads other records: %s instead of %s" % (version, result, expected)

    def run_cell(self, cell, round_number, rate):
        """One run of one cell, with new processes and a new group. A round of 0 is not compared."""
        version, consumers = CELLS[cell]
        cpus = self.cpus["clients"]
        consumers = consumers or len(cpus)
        each = len(cpus) // consumers
        # The CPUs of one physical core are neighbours here, so a consumer with two of them gets one core.
        cpus = [c for core in sorted(core for cache in analysis.read_topology() for core in cache) for c in core if c in cpus]
        groups = [cpus[i * each:(i + 1) * each] for i in range(consumers)]
        name = "%03d-r%d-%s" % (len(self.runs) + 1, round_number, cell)
        w0 = math.ceil(time.time()) + 2 + self.settings["fvm_warm_seconds"]
        w1 = w0 + self.settings["fvm_window_seconds"]
        # The broker is on another node. Both nodes have the clock of the same host.
        probe = "%s/probe-%s" % (Clients.ROOT, name)
        self.broker.account.ssh("mkdir -p " + Clients.ROOT)
        self.broker.account.create_file(probe + ".json", json.dumps({"w0": w0, "w1": w1, "pids": [self.broker_pid], "cpus": self.cpus["broker"]}))
        self.broker.account.ssh("nohup %s > %s.out 2> %s.err < /dev/null &" % (
            self.bound("python3 %s probe %s.json" % (self.beside("on_node.py"), probe)), probe, probe))
        command = self.java(version, each, ["-Dbench.rate=%s" % (rate / consumers), "-Dbench.expect=%s/expected" % Clients.ROOT])
        client = self.on_node(self.node, "run", {
            "base": "%s/runs/%s" % (Clients.ROOT, name), "w0": w0, "w1": w1, "consumers": groups, "port": 9092,
            "command": command + ["run", self.kafka.bootstrap_servers(), self.topic, name, str((w1 + 2) * 1000)]})
        broker = json.loads(self.broker.account.ssh_output("cat %s.out" % probe).decode())
        spec = {"w0": w0, "consumers": groups, "broker_cpus": self.cpus["broker"], "partitions": self.settings["fvm_partitions"],
                "rate": rate, "classes": self.built[version]["classes"]}
        result = analysis.evaluate(client, broker, spec)
        self.runs.append({"name": name, "cell": cell, "round": round_number, "result": result})
        # Saved after every run, so that a test that is stopped has its results too.
        self.save("%s.json" % name, json.dumps({"name": name, "cell": cell, "round": round_number, "spec": spec, "command": command,
                                                "client": client, "broker": broker, "result": result}))
        self.logger.info("%s %.0f MiB/s %.3f s/GiB void=%s flags=%s errors=%s" % (
            name, result.get("mib_s", 0), result.get("total_s_gib", 0), result["void"], result["flags"], result["errors"]))
        return result
