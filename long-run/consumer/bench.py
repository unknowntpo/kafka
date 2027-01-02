# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""
Compares the consumer of this branch with the one of trunk. See README.md for what is measured.

  bench.py full|trial [sections]     needs RESULTS_DIR and DEADLINE (epoch seconds), and runs in the root of the source tree
                                     sections is for example 2,3,4. Without it all of them run.

Sections 2 and 3 take turns, one round of each at a time, so that both have results if the run is cut off.
Estimated time of "full" on 30 CPUs. What does not fit before DEADLINE is left out from the end.
  setup       0.3 h   JDK, two builds, a broker, four topics
  section 1   2.0 h   one new consumer against one trunk consumer, 8 cases, 8 rounds
  section 2   1.7 h   consumers needed for the same traffic, 4 cases, a search and then 5 rounds
  section 3   1.9 h   1, 2 and 4 decoder threads with 1, 4 and 24 partitions, 2 cases, 5 rounds
  section 4   2.1 h   one new consumer at a fixed rate for 2 hours
"""
import gzip, json, os, re, shutil, signal, statistics, subprocess, sys, threading, time
from pathlib import Path

TRUNK = "33ad0889c237a5aa686810ad51ca737d873a87c9"
# git hash of clients/src/main of each version: the build stops if it is another one
TREES = {"trunk": "cc5fb78105dd03f5b82c121228b77c2069a1a6cd", "new": "24f376836667cc3cfb975272d025eb2789d3a7f6"}
FULL = dict(warm=20, window=30, heap=4096, small=28_000_000, lz4=6_000_000, rounds1=8, rounds2=5, rounds3=5, steps=[1, 2, 3, 4, 6, 8],
            cases2=["lz4-custom-parse", "small-custom-parse", "lz4-builtin-light", "small-builtin-light"],
            cases3=["lz4-builtin-light", "lz4-custom-parse"], soak=7200, soak_least=3600, soak_keep=512 << 20, segment=128 << 20, minutes=600,
            # MiB/s of one new consumer in an earlier run of section 1 on the same type of machine, for when section 1 does not run
            best={"lz4-custom-parse": 379, "small-custom-parse": 271.5, "lz4-builtin-light": 2768, "small-builtin-light": 1382.6})
TRIAL = dict(warm=4, window=4, heap=1024, small=4_000_000, lz4=600_000, rounds1=2, rounds2=2, rounds3=2, steps=[1, 2],
             cases2=["lz4-custom-parse", "small-builtin-light"],
             cases3=["lz4-custom-parse"], soak=180, soak_least=60, soak_keep=32 << 20, segment=16 << 20, minutes=30,
             best={"lz4-custom-parse": 175, "small-builtin-light": 617})
MODE = sys.argv[1]
SECTIONS = [int(x) for x in (sys.argv[2] if len(sys.argv) > 2 else "1,2,3,4").split(",")] if __name__ == "__main__" else []
P = {"full": FULL, "trial": TRIAL}[MODE]
HERE, SRC = Path(__file__).resolve().parent, Path.cwd()
OUT, DEADLINE = Path(os.environ["RESULTS_DIR"]), int(os.environ["DEADLINE"])
W = Path.home() / "consumer-bench"
BS, JMX = "localhost:19192", "19999"
CASES = {f"{t}-{d}-{w}": (t, d, w) for t in ("lz4", "small") for d in ("builtin", "custom") for w in ("light", "parse")}
SIZE, CODEC, RATIO = {"lz4": 1024, "small": 100}, {"lz4": "lz4", "small": "none"}, {"lz4": "3", "small": "1"}
HZ = os.sysconf("SC_CLK_TCK")
runs, notes, soak_lines, needed, targets = [], [], [], {}, {}
children, began, failures, number = [], time.time(), 0, 0
variety, broker, cores, jars = {}, None, {}, {}
more_tables = []                # functions that return more lines for the summary, see next.py


def say(text):
    print(time.strftime("%H:%M:%S"), text, flush=True)


def sh(command, log=None, **kw):
    out = open(log, "w") if log else None
    r = subprocess.run(command, shell=isinstance(command, str), stdout=out or subprocess.PIPE, stderr=subprocess.STDOUT, text=True, **kw)
    if r.returncode:
        tail = (Path(log).read_text() if log else r.stdout)[-3000:]
        raise RuntimeError(f"failed: {command}\n{tail}")
    return r.stdout


# ---- CPUs

def numbers(text):
    for part in text.strip().split(","):
        a, _, b = part.partition("-")
        yield from range(int(a), int(b or a) + 1)


def plan_cpus():
    """Whole cores for each job. The consumers get cores of one L3 cache if it has enough of them."""
    allowed = sorted(os.sched_getaffinity(0))
    at = lambda c, p: Path(f"/sys/devices/system/cpu/cpu{c}/{p}")
    found, cache = [], {}
    for c in allowed:
        core = sorted(numbers(at(c, "topology/thread_siblings_list").read_text()))
        if core not in found:
            found.append(core)
        try:
            cache[c] = at(c, "cache/index3/shared_cpu_list").read_text().strip()
        except OSError:
            cache[c] = "unknown"
    if len(found) < 6:
        found = [[c] for c in allowed]                                  # a small machine, for the trial only
    groups = {}
    for core in found:
        groups.setdefault(cache[core[0]], []).append(core)
    order = [core for g in sorted(groups.values(), key=len) for core in g]
    n = len(order)
    harness, brokers = (1, round(n * 4 / 15)) if n >= 6 else (0, 1)
    cores.update(harness=order[:max(1, harness)], broker=order[harness:harness + brokers], consumer=order[harness + brokers:])
    os.sched_setaffinity(0, flat(cores["harness"]))
    say(f"CPUS {json.dumps(cores)} L3 {json.dumps(sorted(set(cache.values())))}")


def flat(list_of_cores):
    return [c for core in list_of_cores for c in core]


class Pinner(threading.Thread):
    """
    Each application thread gets a core for itself. Then each decoder thread and each network thread gets one of the cores
    that are left, in turn. All other threads share the cores that are left after that, or all but those of the application
    threads if that would be fewer than two. With many consumers the application threads get 60% of the cores and share them.
    """
    def __init__(self, pids, consumers, decoders, pool):
        super().__init__(daemon=True)
        self.pids, self.ended, self.done, self.role, self.slots = pids, threading.Event(), {}, {}, {}
        apps = len(pids) * consumers
        alone = min(apps, max(1, round(len(pool) * 0.6)))
        self.apps, rest = pool[:alone], pool[alone:] or pool
        self.decoders = decoders * apps
        self.rest = rest
        others = rest[self.decoders + apps:]
        self.others = flat(others if len(others) >= 2 else rest)

    def place(self, tid, name):
        role = "app" if name == "app" else "dec" if name.startswith("consumer-fetch") else "net" if name.startswith("consumer_backgr") else "other"
        self.role[tid] = role
        if role == "other":
            return self.others
        used = {s for t, (r, s) in self.slots.items() if r == role}
        slot = next(i for i in range(10000) if i not in used)
        self.slots[tid] = role, slot
        return self.apps[slot % len(self.apps)] if role == "app" else self.rest[(slot + (self.decoders if role == "net" else 0)) % len(self.rest)]

    def run(self):
        while not self.ended.wait(0.2):
            alive = set()
            for pid in self.pids:
                try:
                    tids = [int(t) for t in os.listdir(f"/proc/{pid}/task")]
                except OSError:
                    continue
                for tid in tids:
                    alive.add(tid)
                    if tid in self.done:
                        continue
                    try:
                        name = Path(f"/proc/{pid}/task/{tid}/comm").read_text().strip()
                        if name == "java" or name.startswith("Thread-"):
                            continue                                    # it has no name of its own yet
                        cpus = self.place(tid, name)
                        os.sched_setaffinity(tid, cpus)
                        self.done[tid] = cpus
                    except (OSError, ValueError):
                        self.slots.pop(tid, None)
            for tid in [t for t in self.done if t not in alive]:
                del self.done[tid]
                self.slots.pop(tid, None)


def cpu_of_process(pid):
    f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / HZ


def snapshot(pids, pinner):
    s = dict(time=time.time(), all=sum(cpu_of_process(p) for p in pids), broker=cpu_of_process(broker.pid), app=0, dec=0, net=0, other=0)
    for pid in pids:
        for tid in os.listdir(f"/proc/{pid}/task"):
            try:
                s[pinner.role.get(int(tid), "other")] += int(Path(f"/proc/{pid}/task/{tid}/schedstat").read_text().split()[0]) / 1e9
            except OSError:
                pass
    return s


# ---- setup

def setup(topics=(("lz4", 24), ("small", 24), ("lz4", 4), ("lz4", 1))):
    say(f"{MODE}: {json.dumps(P)}")
    say(sh("lscpu | grep -E 'Model name|Thread|Core|L3|NUMA'; free -g | head -2; java -version").strip())
    plan_cpus()
    shutil.rmtree(W, ignore_errors=True)
    (W / "classes").mkdir(parents=True)
    (W / "run").mkdir()
    (OUT / "raw").mkdir(exist_ok=True)
    trunk = W / "trunk"
    sh(f"git init -q {trunk} && git -C {trunk} fetch -q --no-tags --depth=1 https://github.com/apache/kafka {TRUNK} && git -C {trunk} checkout -q --detach FETCH_HEAD")
    everywhere = lambda: os.sched_setaffinity(0, flat(sum(cores.values(), [])))
    for version, tree, task in (("trunk", trunk, "core:releaseTarGz -x siteDocsTar clients:jar"), ("new", SRC, "clients:jar")):
        got = sh(["git", "-C", str(tree), "rev-parse", "HEAD:clients/src/main"]).strip()
        if got != TREES[version]:
            raise RuntimeError(f"the source of {version} is {got}, not {TREES[version]}")
        progress(f"building {version}")
        sh(f"./gradlew --no-daemon -PcommitId=0000000000 {task}", log=OUT / f"build-{version}.log", cwd=tree, preexec_fn=everywhere, stdin=subprocess.DEVNULL)
        (W / version).mkdir(exist_ok=True)
        jar = [j for j in (tree / "clients/build/libs").glob("kafka-clients-*.jar") if not re.search(r"-(test|sources|javadoc|test-fixtures)\.jar$", j.name)]
        jars[version] = W / f"{version}-kafka-clients.jar"
        shutil.copy(jar[0], jars[version])
        say(f"built {version}, clients/src/main {got}")
    (W / "kafka").mkdir()
    sh(f"tar xzf $(ls {trunk}/core/build/distributions/kafka_2.13-*.tgz | grep -v site-docs | head -1) -C {W}/kafka --strip-components=1")
    sh(f"javac -proc:none -nowarn -cp '{jars['trunk']}:{W}/kafka/libs/*' -d {W}/classes {HERE}/java/*.java")
    for s in ("net.core.rmem_max=4194304", "net.core.wmem_max=4194304", "net.ipv4.tcp_rmem=4096 131072 8388608", "net.ipv4.tcp_wmem=4096 16384 8388608"):
        sh(["sudo", "sysctl", "-q", "-w", s])
    start_broker()
    for topic, partitions in topics:
        load(topic, partitions)


def java(version, heap, *args, cpus=None):
    return (["taskset", "-c", ",".join(map(str, cpus))] if cpus else []) + ["java", f"-Xms{heap}m", f"-Xmx{heap}m", "-XX:+UseG1GC",
            f"-Dlog4j2.configurationFile={HERE}/log4j2.properties", *args[:-1], "-cp", f"{jars[version]}:{W}/classes:{W}/kafka/libs/*", *args[-1].split(" ")]


def start_broker():
    """The log is in memory, so that no disk is part of the result."""
    global broker
    shm = Path("/dev/shm")
    data = (shm if shutil.disk_usage(shm).free > (40 << 30 if MODE == "full" else 5 << 30) else W) / "consumer-bench-log"
    shutil.rmtree(data, ignore_errors=True)
    notes.append(f"broker log in {data.parent}")
    (W / "broker.properties").write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:19191
listeners=PLAINTEXT://localhost:19192,CONTROLLER://localhost:19191
advertised.listeners=PLAINTEXT://localhost:19192
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs={data}
num.io.threads=8
num.network.threads=6
socket.send.buffer.bytes=-1
socket.receive.buffer.bytes=-1
offsets.topic.replication.factor=1
log.retention.ms=-1
log.retention.check.interval.ms=5000
""")
    k = W / "kafka/bin"
    sh(f"{k}/kafka-storage.sh format -t $({k}/kafka-storage.sh random-uuid) -c {W}/broker.properties", log=W / "format.log")
    heap = "4g" if MODE == "full" else "1g"
    env = dict(os.environ, KAFKA_HEAP_OPTS=f"-Xms{heap} -Xmx{heap}", LOG_DIR=str(W / "broker-logs"), JMX_PORT=JMX,
               KAFKA_JMX_OPTS="-Dcom.sun.management.jmxremote=true -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=127.0.0.1")
    broker = subprocess.Popen(["taskset", "-c", ",".join(map(str, flat(cores["broker"]))), f"{k}/kafka-server-start.sh", f"{W}/broker.properties"],
                              env=env, stdout=open(W / "broker.out", "w"), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    children.append(broker)
    for _ in range(60):
        if broker.poll() is not None:
            break
        r = subprocess.run([f"{k}/kafka-broker-api-versions.sh", "--bootstrap-server", BS], capture_output=True, text=True)
        if "id: " in r.stdout:
            say("the broker runs")
            return
        time.sleep(1)
    raise RuntimeError("no broker\n" + (W / "broker.out").read_text()[-3000:])


def create(topic, partitions, *configs):
    sh([f"{W}/kafka/bin/kafka-topics.sh", "--bootstrap-server", BS, "--create", "--topic", topic, "--partitions", str(partitions),
        "--replication-factor", "1", *sum((["--config", c] for c in configs), [])])


def tail(topic):
    return (8 << 20) // SIZE[topic]


def load(topic, partitions):
    progress(f"writing {topic} with {partitions} partitions")
    name, pool = f"{topic}-{partitions}", flat(cores["consumer"])
    create(name, partitions)
    line = sh(java("trunk", 2048, f"Load {BS} {name} {partitions} {P[topic]} {SIZE[topic]} {CODEC[topic]} {RATIO[topic]}", cpus=pool))
    line = re.search(r"LOAD .*", line)[0]
    say(line)
    variety[topic] = re.search(r"variety=(\S+)", line)[1]
    for work in ("light", "parse"):                    # what a right pass over each partition gives, read by trunk
        sh(java("trunk", 2048, "-Dbench.work=true", f"-Dbench.size={SIZE[topic]}", f"-Dbench.tail={tail(topic)}", f"-Dbench.parse={str(work == 'parse').lower()}",
                "-Dbench.class=org.apache.kafka.clients.ClientUtils", f"Bench verify {BS} {name}", cpus=pool), log=W / f"expected-{name}-{work}")


# ---- one measurement

def decoders_of(version, decoders):
    return 0 if version == "trunk" else decoders or max(1, min(4, len(flat(cores["consumer"])) // 2))


def at(lines, when, column):
    for a, b in zip(lines, lines[1:]):
        if a[0] <= when <= b[0]:
            return a[column] + (b[column] - a[column]) * (when - a[0]) / max(1, b[0] - a[0])
    return lines[-1][column]


def time_for(seconds):
    return time.time() + seconds < DEADLINE - 300


def pauses(log, after):
    """The pauses of a JVM that began after so many seconds of its life: the median, the longest, and the share of the time."""
    found = [(float(m[1]), float(m[2])) for m in re.finditer(r"^\[([\d.]+)s\].*GC\(\d+\) Pause (?!Full \(Heap Inspection).* ([\d.]+)ms$", log, re.M)]
    found = [f for f in found if f[0] > after]
    if len(found) < 2:
        return {}
    return dict(gc_pause_ms=statistics.median(f[1] for f in found), gc_longest_ms=max(f[1] for f in found),
                gc_share=sum(f[1] for f in found) / 1000 / (found[-1][0] - found[0][0]))


def live_objects(pid, name):
    """What is in the heap after a full collection: all of it is in use."""
    text = sh(["jcmd", str(pid), "GC.class_histogram"])
    (OUT / "raw" / f"{name}.histogram.gz").write_bytes(gzip.compress(text.encode()))
    lines = [l.split() for l in text.splitlines()]
    total = next((int(l[2]) for l in lines if l and l[0] == "Total"), 0)
    return dict(live_mib=total / 1048576, live_most=[[l[3], int(l[1]), round(int(l[2]) / 1048576, 1)] for l in lines if len(l) > 3 and re.match(r"\d+:$", l[0])][:8])


def measure(section, case, version, rnd, partitions=24, processes=1, consumers=1, decoders=None, rate=0, heap=None, options=(), arm=None, histogram=None, may_fail=False):
    """
    Starts the consumers, pins their threads, and adds one entry to runs. rate is in MiB/s for all of them together, 0 is no
    limit. histogram: after so many seconds of the window the objects in the heap are counted, which stops the consumer.
    """
    global failures, number
    topic, deserializer, work = CASES[case]
    lead = 4 if not rate else 12 if processes * consumers == 1 else 18          # a group of several needs some heartbeats
    if not time_for(lead + P["warm"] + P["window"] + 15):
        return None
    if broker.poll() is not None:
        raise RuntimeError("the broker has ended\n" + (W / "broker.out").read_text()[-3000:])
    number += 1
    name, pool, heap, more = f"{topic}-{partitions}", cores["consumer"], heap or P["heap"] // (2 if processes > 1 else 1), list(options)
    start = int(time.time()) + lead
    w0 = start + P["warm"]
    w1 = w0 + P["window"]
    per_consumer = decoders_of(version, decoders)
    procs, files = [], []
    result = dict(n=number, section=section, case=case, version=version, round=rnd, partitions=partitions, processes=processes, consumers=consumers, decoders=per_consumer, target=rate)
    if arm:
        result.update(arm=arm, heap=heap)
    if may_fail:
        result["may_fail"] = True
    counters = subprocess.Popen(["java", "-Xmx256m", "-cp", str(W / "classes"), "Counters", JMX, f"{w0}000", f"{w1}000"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    children.append(counters)
    try:
        for i in range(processes):
            base = W / "run" / str(i)
            for f in W.glob(f"run/{i}.*"):
                f.unlink()
            options = [f"-Xlog:gc:file={base}.gc", f"-Dbench.tail={tail(topic)}", "-Dbench.receiveBuffer=-1", "-Dbench.class=org.apache.kafka.clients.ClientUtils",
                       f"-Dbench.rate={rate / processes}", f"-Dbench.expect={W}/expected-{name}-{work}", "-Dbench.work=true", f"-Dbench.size={SIZE[topic]}",
                       f"-Dbench.consumers={consumers}", f"-Dbench.processes={processes}", "-Dbench.pause=false", f"-Dbench.start={start}000", f"-Dbench.window={w0}000,{w1}000"]
            if deserializer == "custom":
                options.append("-Dbench.deserializer=" + ("CopyDeserializer" if work == "light" else "FieldsDeserializer"))
                if version == "new":
                    options.append("-Dc3x.deserializerPerThread=true")
            elif work == "parse":
                options.append("-Dbench.parse=true")
            options += more
            if decoders and version == "new":
                options.append(f"-Dc3x.decoderThreads={decoders}")
            files.append(base)
            procs.append(subprocess.Popen(java(version, heap, *options, f"Screen run {BS} {name} g{number}-{start} {w1 + (1 if histogram is None else 8)}000", cpus=flat(pool)),
                                          stdout=open(f"{base}.out", "w"), stderr=open(f"{base}.err", "w")))
        children.extend(procs)
        pids = [p.pid for p in procs]
        pinner = Pinner(pids, consumers, per_consumer, pool)
        pinner.start()
        time.sleep(max(0, w0 - time.time()))
        a = snapshot(pids, pinner)
        if histogram is not None and histogram < P["window"]:
            time.sleep(max(0, w0 + histogram - time.time()))
            result.update(live_objects(pids[0], f"{number:04d}"))
        time.sleep(max(0, w1 - time.time()))
        b = snapshot(pids, pinner)
        rss = sum(int(Path(f"/proc/{p}/statm").read_text().split()[1]) * 4096 for p in pids)
        result["cpus"] = {r: sorted({",".join(map(str, sorted(pinner.done[t]))) for t, x in list(pinner.role.items()) if x == r and t in pinner.done}) for r in ("app", "dec", "net", "other")}
        if histogram is not None and histogram >= P["window"]:
            result.update(live_objects(pids[0], f"{number:04d}"))
        for p in procs:
            if p.wait(timeout=60):
                raise RuntimeError("a consumer failed")
        pinner.ended.set()
        broker_counts = json.loads(counters.communicate(timeout=30)[0])
        seconds = b["time"] - a["time"]
        records = fetches = polls = parts = polled = passes = lag = 0
        heaps, work_ns, latency = [], [], []
        for base in files:
            out = Path(f"{base}.out").read_text().splitlines()
            kinds = {}
            for line in out:
                kinds.setdefault(line.split(" ", 1)[0], []).append(line.split())
            if kinds["CODE"][0][1] != str(jars[version]):
                raise RuntimeError(f"the wrong jar: {kinds['CODE'][0]}")
            done = [int(x) for x in kinds["DONE"][0][1:]]
            if done[0] or done[2]:
                raise RuntimeError(f"WRONG RECORDS: {done}")
            passes += done[1]
            f = [[int(l[1]), int(l[3])] for l in kinds["F"]]
            t = [[int(l[1]), int(l[6])] for l in kinds["T"]]
            records += at(f, b["time"] * 1000, 1) - at(f, a["time"] * 1000, 1)
            fetches += at(t, b["time"] * 1000, 1) - at(t, a["time"] * 1000, 1)
            if rate:
                last = min(kinds["L"], key=lambda l: abs(int(l[1]) - w1 * 1000))
                lag += rate / processes * 1048576 / SIZE[topic] * (int(last[1]) / 1000 - start) - sum(max(0, int(x)) for x in last[2:])
                latency.append(int(kinds["H"][0][3]) / 1000)
            q = [int(x) for x in kinds["Q"][0][1:]]
            polls, parts, polled = polls + q[0], parts + q[1], polled + q[2]
            x = [int(v) for v in kinds["W"][0][1:]]
            work_ns.append(x[1] / max(1, x[0]))
            h = [int(m[1]) for m in re.finditer(r"Pause Young.*->(\d+)M", Path(f"{base}.gc").read_text())][-9:]
            heaps.append(statistics.median(h) if h else 0)
        mib = records * SIZE[topic] / 1048576
        cpu = b["all"] - a["all"]
        result.update(ok=True, mib_s=mib / seconds, cpu_cores=cpu / seconds, cpu_per_gib=cpu / max(mib / 1024, 1e-9), broker_cores=(b["broker"] - a["broker"]) / seconds,
                      fetches_s=fetches / seconds, broker_fetches_s=broker_counts["FetchConsumer.count"] / P["window"], connections=broker_counts["connections.max"],
                      heap_after_gc_mib=sum(heaps), rss_mib=rss / 1048576, work_ns=statistics.mean(work_ns), records_per_poll=polled / max(1, polls), checked_passes=passes,
                      **{f"{r}_cores": (b[r] - a[r]) / seconds for r in ("app", "dec", "net", "other")})
        result.update(pauses(Path(f"{files[0]}.gc").read_text(), lead + P["warm"]))
        if rate:
            result.update(lag_s=lag * SIZE[topic] / 1048576 / rate, p99_ms=max(latency))
            result["kept_up"] = result["mib_s"] >= 0.98 * rate and result["lag_s"] < 1
        failures = 0
    except (RuntimeError, OSError, KeyError, IndexError, ValueError, subprocess.TimeoutExpired) as e:
        errors = "".join(Path(f"{f}.err").read_text()[:1500] for f in files if Path(f"{f}.err").exists())
        result.update(ok=False, error=f"{type(e).__name__} {e}", stderr=errors[:3000])
        failures += not may_fail
    finally:
        for p in procs + [counters]:
            if p.poll() is None:
                p.kill()
                p.wait()
            children.remove(p) if p in children else None
    runs.append(result)
    with open(OUT / "runs.jsonl", "a") as f:
        f.write(json.dumps(result) + "\n")
    for base in files:
        for kind in ("gc", "out"):
            if Path(f"{base}.{kind}").exists():
                text = Path(f"{base}.{kind}").read_text()
                text = "\n".join(l for l in text.splitlines() if not re.match(r"[LFBO] ", l))      # the lines of each 0.1 s are too many to keep
                (OUT / "raw" / f"{number:04d}-{base.name}.{kind}.gz").write_bytes(gzip.compress(text.encode()))
    # the whole entry, so that the log is enough if the files are lost
    say("RUN " + json.dumps({k: round(v, 3) if isinstance(v, float) else v for k, v in result.items()}))
    progress()
    if failures >= 5:
        raise RuntimeError("five measurements in a row failed")
    return result


# ---- the sections

def section1():
    for r in range(1, P["rounds1"] + 1):
        for i, case in enumerate(CASES):
            for version in ("trunk", "new") if (r + i) % 2 else ("new", "trunk"):
                measure(1, case, version, r)


def best(case):
    found = [x["mib_s"] for x in runs if x["ok"] and x["section"] == 1 and x["case"] == case and x["version"] == "new"]
    return statistics.median(found) if found else None if 1 in SECTIONS else P["best"].get(case)


WAYS = {"new": ("new", lambda n: dict(processes=n)), "trunk processes": ("trunk", lambda n: dict(processes=n)), "trunk one process": ("trunk", lambda n: dict(consumers=n))}


def section2_search():
    """The traffic is 90% of what one new consumer can do. Which number of consumers keeps up with it?"""
    for case in P["cases2"]:
        if not best(case):
            continue
        targets[case] = rate = round(0.9 * best(case))
        for way, (version, shape) in WAYS.items():
            for n in P["steps"]:
                if way == "trunk one process" and n == 1:
                    continue                                            # the same as one process with one
                x = measure(2, case, version, 0, rate=rate, **shape(n))
                if x and x["ok"] and x["kept_up"]:
                    needed[case, way] = n
                    break


def section2_round(r):
    for case, rate in targets.items():
        order = list(WAYS)
        order = order[r % 3:] + order[:r % 3]
        for way in order if r % 2 else order[::-1]:
            version, shape = WAYS[way]
            measure(2, case, version, r, rate=rate, **shape(needed.get((case, way), P["steps"][-1])))


def section3_round(r):
    arms = [(p, v, d) for p in (1, 4, 24) for v, d in (("trunk", None), ("new", 1), ("new", 2), ("new", 4))]
    for case in P["cases3"]:
        turned = arms[r * 5 % 12:] + arms[:r * 5 % 12]
        for p, v, d in turned if r % 2 else turned[::-1]:
            measure(3, case, v, r, partitions=p, decoders=d)


def sections2and3():
    if 2 in SECTIONS:
        section2_search()
    for r in range(1, max(P["rounds2"], P["rounds3"]) + 1):
        if 2 in SECTIONS and r <= P["rounds2"]:
            section2_round(r)
        if 3 in SECTIONS and r <= P["rounds3"]:
            section3_round(r)


def section4():
    """A producer writes at a fixed rate, and one new consumer with a custom deserializer reads it. One line for each minute."""
    left = DEADLINE - time.time() - 600
    length = int(min(P["soak"], left))
    if length < P["soak_least"]:
        notes.append("section 4 was left out: no time")
        return
    case = "lz4-custom-parse"
    rate = round(min(600, 0.6 * (best(case) or 300)))
    create("soak", 24, "message.timestamp.type=LogAppendTime", f"retention.bytes={P['soak_keep']}", f"segment.bytes={P['segment']}", "file.delete.delay.ms=1000")
    pool = cores["consumer"]
    k = 3 if len(pool) >= 10 else 1
    writers, pool = flat(pool[-k:]), pool[:-k]
    (W / "nothing").write_text("")
    start = int(time.time()) + 12
    end, base = start + length, W / "run" / "soak"
    notes.append(f"section 4: {length} s at {rate} MiB/s, consumer on {pool}, producer on {writers}")
    producer = subprocess.Popen(java("trunk", 2048 if MODE == "full" else 512, f"LiveLoad {BS} soak 24 {rate} 1024 lz4 {variety['lz4']} {start}000 {end}000 {k}", cpus=writers),
                                stdout=open(f"{base}-producer.out", "w"), stderr=open(f"{base}-producer.err", "w"))
    consumer = subprocess.Popen(java("new", P["heap"], "-XX:+AlwaysPreTouch", f"-Xlog:gc:file={base}.gc", "-Dbench.live=true", "-Dbench.rate=0", f"-Dbench.expect={W}/nothing", "-Dbench.work=true",
                                     "-Dbench.size=1024", "-Dbench.class=org.apache.kafka.clients.ClientUtils", f"-Dbench.start={start}000", f"-Dbench.window={start + 30}000,{end}000",
                                     "-Dbench.deserializer=FieldsDeserializer", "-Dc3x.deserializerPerThread=true", f"Screen run {BS} soak soak {end + 2}000", cpus=flat(pool)),
                                stdout=open(f"{base}.out", "w"), stderr=open(f"{base}.err", "w"))
    children.extend([producer, consumer])
    pinner = Pinner([consumer.pid], 1, decoders_of("new", None), pool)
    pinner.start()
    step = 60 if MODE == "full" else 20
    out, sent, collector = open(f"{base}.out"), open(f"{base}-producer.out"), open(f"{base}.gc") if Path(f"{base}.gc").exists() else None
    before = last = written = None
    time.sleep(max(0, start + step - time.time()))
    before, previous = snapshot([consumer.pid], pinner), None
    for minute in range(1, length // step + 1):
        time.sleep(max(0, start + minute * step - 0.5 - time.time()))
        if consumer.poll() is not None or producer.poll() is not None or broker.poll() is not None:
            break
        now = snapshot([consumer.pid], pinner)
        for line in out:
            if line.startswith("F ") and line.endswith("\n"):
                last = line.split()
        for line in sent:
            if line.startswith("S ") and line.endswith("\n"):
                written = line.split()
        collector = collector or open(f"{base}.gc")
        gcs = [(int(m[1]), float(m[2])) for m in re.finditer(r"Pause Young.*->(\d+)M\(\d+M\) ([\d.]+)ms", collector.read())]
        entry = dict(second=minute * step, done=int(last[3]), written=sum(map(int, written[4::3])), rss_mib=int(last[9]) >> 20,
                     heap_after_gc_mib=statistics.median(g[0] for g in gcs) if gcs else None, gcs=len(gcs), longest_gc_ms=max((g[1] for g in gcs), default=0),
                     at=int(last[1]) / 1000, oldest_ms=int(last[8]))
        entry["behind_s"] = (entry["written"] - entry["done"]) / (rate * 1024)
        if previous:
            gap = entry["at"] - previous["at"]
            entry["mib_s"] = (entry["done"] - previous["done"]) / 1024 / gap
            entry.update({f"{r}_cores": (now[r] - before[r]) / (now["time"] - before["time"]) for r in ("all", "app", "dec", "net", "broker")})
            soak_lines.append(entry)
            with open(OUT / "soak.jsonl", "a") as f:
                f.write(json.dumps(entry) + "\n")
            say("SOAK " + " ".join(f"{a}={v:.2f}" if isinstance(v, float) else f"{a}={v}" for a, v in entry.items() if a != "at"))
        before, previous = now, entry
        progress(f"section 4, {minute * step} of {length} s")
    for p in (consumer, producer):
        try:
            p.wait(timeout=90)
        except subprocess.TimeoutExpired:
            p.kill()
        children.remove(p)
    pinner.ended.set()
    text = Path(f"{base}.out").read_text().splitlines()
    done = [l for l in text if re.match(r"DONE|G |H ", l)]
    good = consumer.returncode == 0 and producer.returncode == 0 and any(re.match(r"DONE 0 \d+ 0", l) for l in done) and "G 0" in done
    notes.append(f"section 4 ended {'well' if good else 'BADLY'}: consumer {consumer.returncode}, producer {producer.returncode}, {done}")
    say(notes[-1])
    for suffix in (".gc", ".err", "-producer.err"):
        if Path(f"{base}{suffix}").exists():
            (OUT / "raw" / f"soak{suffix}.gz").write_bytes(gzip.compress(Path(f"{base}{suffix}").read_bytes()))
    if not good:
        raise RuntimeError("section 4 failed")


# ---- reports

def progress(what=None):
    last = runs[-1] if runs else None
    text = [what or (f"section {last['section']}, round {last['round']}, {last['case']}" if last else "starting"),
            f"{len(runs)} measurements, {sum(not r['ok'] for r in runs)} failed, {(time.time() - began) / 3600:.1f} h since the start, {(DEADLINE - time.time()) / 3600:.1f} h left"]
    (OUT / "progress.md").write_text("\n\n".join(text) + "\n\n" + summary() + "\n")


def middle(found, key):
    return statistics.median(x[key] for x in found)


def ratios(a, b, key):
    """Of the same round: median, lowest and highest."""
    of = {x["round"]: x[key] for x in b}
    r = [x[key] / of[x["round"]] for x in a if of.get(x["round"])]
    return f"{statistics.median(r):.2f} ({min(r):.2f} to {max(r):.2f})" if r else "-"


def summary(end=None):
    good = [r for r in runs if r["ok"]]
    out = [f"# Consumer of this branch against trunk ({MODE})", ""]
    if MODE == "trial":
        out += ["This is a trial of the script on a small machine. **The numbers mean nothing.**", ""]
    out += [f"{end or 'Still running.'} {len(runs)} measurements, {len(runs) - len(good)} failed.", "",
            f"Trunk is {TRUNK[:10]}. All numbers are medians over the rounds. A ratio compares the two versions in the same round: median (lowest to highest).", ""]
    if any(r["section"] == 1 for r in good):
        out += ["## 1. One new consumer against one trunk consumer, 24 partitions, no rate limit", "",
                "| data, deserializer, work | rounds | decoder threads of new | trunk MiB/s | new MiB/s | new / trunk | trunk cores used | new cores used | trunk CPU s/GiB | new CPU s/GiB | trunk heap after GC MiB | new heap after GC MiB |", "|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
        for case in CASES:
            t, n = ([r for r in good if r["section"] == 1 and r["case"] == case and r["version"] == v] for v in ("trunk", "new"))
            if t and n:
                out.append(f"| {case} | {min(len(t), len(n))} | {middle(n, 'decoders'):.0f} | {middle(t, 'mib_s'):.0f} | {middle(n, 'mib_s'):.0f} | {ratios(n, t, 'mib_s')} | {middle(t, 'cpu_cores'):.2f} | {middle(n, 'cpu_cores'):.2f} | {middle(t, 'cpu_per_gib'):.2f} | {middle(n, 'cpu_per_gib'):.2f} | {middle(t, 'heap_after_gc_mib'):.0f} | {middle(n, 'heap_after_gc_mib'):.0f} |")
        out.append("")
    if targets:
        out += ["## 2. Consumers needed for the same traffic", "", "The traffic is 90% of what one new consumer can do without a limit. \"Needed\" is the smallest number that kept up in the search "
                f"(of {P['steps']}). The other columns are from the rounds after it.", "",
                "| case | MiB/s | consumers | needed | decoder threads of each | rounds kept up | client cores used | broker CPU cores | fetches/s | connections | client heap after GC MiB | client RSS MiB | p99 ms |", "|---|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
        for case, rate in targets.items():
            for way, v, many in (("new", "new", None), ("trunk processes", "trunk", False), ("trunk one process", "trunk", True)):
                f = [r for r in good if r["section"] == 2 and r["case"] == case and r["version"] == v and r["round"] and (many is None or (r["consumers"] > 1) == many)]
                if f:
                    out.append(f"| {case} | {rate} | {way} | {needed.get((case, way), 'more than ' + str(P['steps'][-1]))} | {middle(f, 'decoders'):.0f} | {sum(r['kept_up'] for r in f)} of {len(f)} | {middle(f, 'cpu_cores'):.2f} | {middle(f, 'broker_cores'):.2f} | "
                               f"{middle(f, 'broker_fetches_s'):.0f} | {middle(f, 'connections'):.0f} | {middle(f, 'heap_after_gc_mib'):.0f} | {middle(f, 'rss_mib'):.0f} | {middle(f, 'p99_ms'):.0f} |")
        out.append("")
    if any(r["section"] == 3 for r in good):
        out += ["## 3. Decoder threads and partitions, one consumer", "", "MiB/s, and in brackets the cores that the client used.", "", "| case | partitions | rounds | trunk | new, 1 decoder | new, 2 decoders | new, 4 decoders |", "|---|--:|--:|--:|--:|--:|--:|"]
        for case in P["cases3"]:
            for p in (1, 4, 24):
                cells = [[r for r in good if r["section"] == 3 and r["case"] == case and r["partitions"] == p and r["decoders"] == d] for d in (0, 1, 2, 4)]
                out.append(f"| {case} | {p} | {min(map(len, cells))} | " + " | ".join(f"{middle(c, 'mib_s'):.0f} ({middle(c, 'cpu_cores'):.2f})" if c else "-" for c in cells) + " |")
        out.append("")
    if soak_lines:
        out += ["## 4. One new consumer at a fixed rate", "", f"It has {decoders_of('new', None)} decoder threads.", "", "| minutes | MiB/s | behind, s (most) | heap after GC MiB | RSS MiB | client cores used | longest GC ms |", "|---|--:|--:|--:|--:|--:|--:|"]
        size = 600 if MODE == "full" else 60
        groups = {}
        for x in soak_lines:
            groups.setdefault((x["second"] - 1) // size, []).append(x)
        for g, x in groups.items():
            heap = [y for y in x if y["heap_after_gc_mib"] is not None]
            out.append(f"| {g * size // 60} to {(g + 1) * size // 60} | {middle(x, 'mib_s'):.0f} | {max(y['behind_s'] for y in x):.2f} | {middle(heap, 'heap_after_gc_mib') if heap else 0:.0f} | {middle(x, 'rss_mib'):.0f} | {middle(x, 'all_cores'):.2f} | {max(y['longest_gc_ms'] for y in x):.1f} |")
        out.append("")
    for table in more_tables:
        out += table()
    out += ["## Setup", "", f"- CPUs: {json.dumps(cores)}", *(f"- {n}" for n in notes), ""]
    bad = [r for r in runs if not r["ok"]]
    out += [f"- failed: {r['n']} section {r['section']} {r['case']} {r['version']}: {r['error'][:200]}" for r in bad[:20]]
    (OUT / "summary.md").write_text("\n".join(out) + "\n")
    return "\n".join(out)


def stop(*_):
    raise SystemExit("stopped by a signal")


def work_of_sections():
    setup()
    for section, of in ((section1, {1}), (sections2and3, {2, 3}), (section4, {4})):
        if of & set(SECTIONS):
            say(f"{section.__name__} starts")
            section()


def main(work=work_of_sections, name=None):
    signal.signal(signal.SIGTERM, stop)
    if MODE == "full" and os.cpu_count() < 24:
        raise SystemExit("full needs 24 CPUs or more")
    end, code = "It ended early.", 1
    try:
        work()
        planned = time_for(P["warm"] + P["window"] + 30)
        end = f"{name or 'Sections ' + ', '.join(map(str, SECTIONS))}: all is done." if planned else "The time was over before the sections were done."
        code = 0
        if any("WRONG RECORDS" in r.get("error", "") for r in runs):
            end, code = "**A consumer returned wrong records.**", 1
        elif any(not r["ok"] and not r.get("may_fail") for r in runs):
            end += " Some measurements failed, see below."
            code = 1 if MODE == "trial" else 0
    except BaseException as e:
        end = f"It ended early: {type(e).__name__} {str(e)[:1500]}"
        raise
    finally:
        for p in children:
            if p.poll() is None:
                p.terminate()
        summary(end)
        say(end)
        shutil.rmtree("/dev/shm/consumer-bench-log", ignore_errors=True)
    sys.exit(code)


if __name__ == "__main__":
    main()
