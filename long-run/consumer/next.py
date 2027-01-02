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
More measurements with the consumer of this branch and the one of trunk. It uses bench.py. See README.md.

  next.py full|trial        needs RESULTS_DIR and DEADLINE (epoch seconds), and runs in the root of the source tree

The parts take turns, one round of each at a time. Estimated time of "full" on 30 CPUs:
  setup         0.2 h   JDK, two builds, a broker, two topics
  heap          1.3 h   what is in the heap with a deserializer that parses, and what limits it; 5 rounds
  cluster       1.3 h   CPU, memory and connections of 3 brokers, a controller and the consumers at the same traffic; 5 rounds
  burst         1.4 h   the traffic goes to three times as much and back; 2 rounds
  coordinator   0.4 h   1000 and 4000 consumers that only send heartbeats; 2 rounds
"""
import json, os, re, shutil, statistics, subprocess, time
from pathlib import Path

import bench as b
from bench import OUT, W, flat, middle, say, sh

MODE = b.MODE
FULL = dict(rounds=5, heap_rounds=3, burst_rounds=2, members_rounds=2,
            cluster={"lz4": 300, "small": 180}, steps=[2, 3, 4], live_warm=15, live_window=30, cluster_heap=2048,
            bursts=[(100, 300), (135, 405)], phases=(90, 120, 180), members=[1000, 4000], settle=45)
TRIAL = dict(rounds=1, heap_rounds=1, burst_rounds=1, members_rounds=1,
             cluster={"lz4": 50, "small": 40}, steps=[1, 2], live_warm=8, live_window=8, cluster_heap=512,
             bursts=[(40, 120)], phases=(15, 20, 25), members=[40, 120], settle=10)
Q = {"full": FULL, "trial": TRIAL}[MODE]
KAFKA = W / "kafka/bin"
TLS = W / "tls"
nodes, chosen = {}, {}          # the processes of the cluster; (data, version) -> how many consumers or partitions
burst_lines, member_lines, cluster_lines = [], [], []


def record(lines, entry):
    """The whole entry is in the log too, so that the log is enough if the files are lost."""
    lines.append(entry)
    with open(OUT / "more.jsonl", "a") as f:
        f.write(json.dumps(entry) + "\n")
    say("MORE " + json.dumps({k: round(v, 3) if isinstance(v, float) else v for k, v in entry.items() if k != "seconds"}))
    b.progress(f"{entry['part']}, round {entry['round']}")


def topics(bootstrap, *args):
    sh([str(KAFKA / "kafka-topics.sh"), "--bootstrap-server", bootstrap, *args])


def stop(processes):
    for p in processes:
        if p.poll() is None:
            p.terminate()
    for p in processes:
        try:
            p.wait(timeout=30)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
        if p in b.children:
            b.children.remove(p)


# ---- one consumer and its heap

def heap_round(r):
    light = [("lz4-custom-light", 160), ("small-custom-light", 160), ("lz4-custom-light", 671), ("small-custom-light", 671)]
    arms = []
    for case in ("lz4-custom-parse", "small-custom-parse"):
        arms += [(case, "160", b.P["heap"], 160, None), (case, "671", b.P["heap"], 671, None), (case, "160, 16 MiB", b.P["heap"], 160, 16 << 20)]
        if r <= Q["heap_rounds"]:
            arms += [(case, "160, heap / 4", b.P["heap"] // 4, 160, None), (case, "160, heap / 8", b.P["heap"] // 8, 160, None)]
    arms += [(case, str(each), b.P["heap"], each, None) for case, each in light]
    turn = (r - 1) * 5 % len(arms)
    for case, arm, heap, each, limit in arms[turn:] + arms[:turn]:
        options = [f"-Dc3x.customRecordOverhead={each}"] + ([f"-Dbench.decodedLimit={limit}"] if limit else [])
        b.measure(5, case, "new", r, heap=heap, options=options, arm=arm, histogram=b.P["window"], may_fail=heap < b.P["heap"])
    if r <= Q["burst_rounds"]:
        seconds = b.P["window"] // 2                                    # the application stops in the first half of the window
        for case in ("lz4-custom-parse", "small-custom-parse"):
            b.measure(5, case, "new", r, options=[f"-Dbench.phases=0 0 {seconds} 0 1"], arm="application stops", histogram=max(1, seconds - 3))
    if r == 1:
        for each in (160, 671):
            b.measure(5, "small-custom-parse", "new", r, options=[f"-Dc3x.customRecordOverhead={each}", "-Dbench.extra=65536"],
                      arm=f"{each}, results of 64 KiB", histogram=b.P["window"], may_fail=True)


def heap_table():
    runs = [x for x in b.runs if x["section"] == 5]
    if not runs:
        return []
    out = ["## Heap of one new consumer", "",
           f"No rate limit, 24 partitions. 160 and 671 are the bytes that each record counts in addition to its size. 16 MiB is the limit of decoded records in place of 32. The heap is {b.P['heap']} MiB, or a part of it. "
           "\"In use\" is what a full collection leaves, at the end of the run or while the application has stopped.", "",
           "| case | arm | rounds | failed | MiB/s | client cores used | in use MiB | after a young GC MiB | GC pause ms | longest ms | share of time in GC |", "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    for case, arm in dict.fromkeys((x["case"], x["arm"]) for x in runs):
        all_ = [x for x in runs if (x["case"], x["arm"]) == (case, arm)]
        good = [x for x in all_ if x["ok"]]
        cell = lambda key, form: format(statistics.median(x[key] for x in good if key in x), form) if any(key in x for x in good) else "-"
        out.append(f"| {case} | {arm} | {len(good)} | {len(all_) - len(good)} | {cell('mib_s', '.0f')} | {cell('cpu_cores', '.2f')} | {cell('live_mib', '.0f')} | {cell('heap_after_gc_mib', '.0f')} | {cell('gc_pause_ms', '.1f')} | "
                   f"{cell('gc_longest_ms', '.1f')} | {cell('gc_share', '.1%')} |")
    return out + [""]


# ---- a producer that writes while the consumers read

def live(name, bootstrap, topic, partitions, version, count, data, work, rates, start, w0, w1, consumer_pool, writer_cpus, client=None, options=(), heap=None):
    """Starts the producer and the consumers. Returns their processes, the files of the consumers, and the one that pins the threads."""
    base = W / "run" / name
    for f in base.parent.glob(f"{name}*"):
        f.unlink()
    file = [f"-Dbench.client={client}"] if client else []
    writers = 3 if MODE == "full" else 1
    producer = subprocess.Popen(b.java("trunk", 2048 if MODE == "full" else 512, f"-Xlog:gc:file={base}-producer.gc", *file,
                                       f"LiveLoad {bootstrap} {topic} {partitions} {rates} {b.SIZE[data]} {b.CODEC[data]} {b.variety[data]} {start}000 {w1 + 2}000 {writers}", cpus=writer_cpus),
                                stdout=open(f"{base}-producer.out", "w"), stderr=open(f"{base}-producer.err", "w"))
    consumers, files = [], []
    (W / "nothing").write_text("")
    for i in range(count):
        c = f"{base}-{i}"
        files.append(c)
        flags = [f"-Xlog:gc:file={c}.gc", "-Dbench.live=true", "-Dbench.rate=0", f"-Dbench.expect={W}/nothing", "-Dbench.work=true", f"-Dbench.size={b.SIZE[data]}",
                 "-Dbench.class=org.apache.kafka.clients.ClientUtils", f"-Dbench.start={start}000", f"-Dbench.window={w0}000,{w1}000", "-Dbench.receiveBuffer=-1",
                 "-Dbench.deserializer=FieldsDeserializer", *file, *options]
        if version == "new":
            flags.append("-Dc3x.deserializerPerThread=true")
        consumers.append(subprocess.Popen(b.java(version, heap or b.P["heap"] // (2 if count > 1 else 1), *flags, f"Screen run {bootstrap} {topic} {topic} {w1 + 1}000", cpus=flat(consumer_pool)),
                                          stdout=open(f"{c}.out", "w"), stderr=open(f"{c}.err", "w")))
    b.children.extend([producer, *consumers])
    decoders = max(1, min(4, len(flat(consumer_pool)) // 2)) if version == "new" else 0
    pinner = b.Pinner([p.pid for p in consumers], 1, decoders, consumer_pool)
    pinner.start()
    return producer, consumers, files, pinner, decoders


def lines_of(path, kind):
    """The whole lines of one kind, as numbers."""
    return [[float(x) for x in l.split()[1:]] for l in Path(path).read_text().splitlines(True) if l.startswith(kind + " ") and l.endswith("\n")]


def check(producer, consumers, files, expect_gaps=False):
    for p in [producer, *consumers]:
        if p.wait(timeout=60):
            raise RuntimeError("a client failed: " + "".join(Path(f"{f}.err").read_text()[:1500] for f in files) + Path(str(files[0])[:-2] + "-producer.err").read_text()[:1500])
    for f in files:
        done = lines_of(f"{f}.out", "DONE")[0]
        if done[0]:
            raise RuntimeError(f"WRONG RECORDS: {done}")
        if lines_of(f"{f}.out", "G")[0][0] and not expect_gaps:
            raise RuntimeError("records were deleted before they were read")


def keep(files, name):
    """Keeps what the clients wrote once a second, and the log of their collector."""
    for f in files:
        for kind in ("gc", "out"):
            if Path(f"{f}.{kind}").exists():
                text = "\n".join(l for l in Path(f"{f}.{kind}").read_text().splitlines() if not re.match(r"[LFBOS] ", l))
                (OUT / "raw" / f"{name}-{Path(f).name}.{kind}.gz").write_bytes(b.gzip.compress(text.encode()))


def attempt(lines, entry, run):
    """One measurement. One that fails is kept as failed, and the next one starts."""
    try:
        entry.update(run())
        entry["ok"] = True
    except (RuntimeError, OSError, KeyError, IndexError, ValueError, StopIteration, subprocess.TimeoutExpired, subprocess.CalledProcessError) as e:
        entry.update(ok=False, error=f"{type(e).__name__} {e}"[:2500])
    record(lines, entry)
    if len(lines) >= 4 and not any(x["ok"] for x in lines[-4:]):
        raise RuntimeError("four measurements in a row failed")
    return entry


# ---- the whole cluster

def plan_cluster():
    """One core for the controller, two for each broker, two for the producer, which the harness shares, and the others for the consumers."""
    order = b.cores["harness"] + b.cores["broker"] + b.cores["consumer"]
    if len(order) >= 15:
        return dict(writers=order[:2], controller=order[2:3], brokers=[order[3:5], order[5:7], order[7:9]], consumers=order[9:])
    return dict(writers=order[:1], controller=order[:1], brokers=[order[:1]] * 3, consumers=order[1:])


def keys():
    """One certificate that is valid for localhost, for all brokers."""
    TLS.mkdir(exist_ok=True)
    sh(f"keytool -genkeypair -alias broker -keyalg RSA -keysize 2048 -validity 30 -dname CN=localhost -ext SAN=dns:localhost,ip:127.0.0.1 -storetype PKCS12 -keystore {TLS}/broker.p12 -storepass benchmark"
       f" && keytool -exportcert -alias broker -keystore {TLS}/broker.p12 -storepass benchmark -file {TLS}/broker.crt"
       f" && keytool -importcert -noprompt -alias broker -file {TLS}/broker.crt -storetype PKCS12 -keystore {TLS}/trust.p12 -storepass benchmark")
    (TLS / "plain.properties").write_text("acks=all\n")
    (TLS / "tls.properties").write_text(f"acks=all\nsecurity.protocol=SSL\nssl.truststore.location={TLS}/trust.p12\nssl.truststore.password=benchmark\nssl.truststore.type=PKCS12\n")


def start_cluster():
    data = W / "cluster"
    shutil.rmtree(data, ignore_errors=True)
    data.mkdir()
    plan = plan_cluster()
    cluster_id = sh([str(KAFKA / "kafka-storage.sh"), "random-uuid"]).strip()
    for i in range(4):
        broker = i > 0
        listeners = f"PLAINTEXT://localhost:2920{i},SSL://localhost:2930{i},INTERNAL://localhost:2940{i}" if broker else "CONTROLLER://localhost:29100"
        file = data / f"{i}.properties"
        file.write_text(f"""process.roles={'broker' if broker else 'controller'}
node.id={i + 1}
controller.quorum.voters=1@localhost:29100
listeners={listeners}
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SSL:SSL,INTERNAL:PLAINTEXT
log.dirs={data}/log-{i}
socket.send.buffer.bytes=-1
socket.receive.buffer.bytes=-1
""" + (f"""advertised.listeners={listeners}
inter.broker.listener.name=INTERNAL
ssl.keystore.location={TLS}/broker.p12
ssl.keystore.password=benchmark
ssl.keystore.type=PKCS12
num.network.threads=3
num.io.threads=8
offsets.topic.replication.factor=3
default.replication.factor=3
min.insync.replicas=2
""" if broker else ""))
        sh([str(KAFKA / "kafka-storage.sh"), "format", "-t", cluster_id, "-c", str(file)])
        heap = Q["cluster_heap"] if broker else Q["cluster_heap"] // 2
        env = dict(os.environ, KAFKA_HEAP_OPTS=f"-Xms{heap}m -Xmx{heap}m", LOG_DIR=f"{data}/out-{i}", KAFKA_OPTS=f"-Xlog:gc:file={data}/{i}.gc")
        if broker:
            env.update(JMX_PORT=str(19990 + i), KAFKA_JMX_OPTS="-Dcom.sun.management.jmxremote=true -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Djava.rmi.server.hostname=127.0.0.1")
        cpus = flat(plan["brokers"][i - 1] if broker else plan["controller"])
        p = subprocess.Popen(["taskset", "-c", ",".join(map(str, cpus)), str(KAFKA / "kafka-server-start.sh"), str(file)], env=env, stdout=open(data / f"{i}.out", "w"), stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        b.children.append(p)
        nodes["controller" if i == 0 else f"broker {i}"] = p
    for _ in range(60):
        r = subprocess.run([str(KAFKA / "kafka-broker-api-versions.sh"), "--bootstrap-server", "localhost:29201"], capture_output=True, text=True)
        if r.stdout.count("id: ") >= 3:
            return
        time.sleep(1)
    raise RuntimeError("no cluster\n" + (data / "1.out").read_text()[-2000:])


def stop_cluster():
    stop(nodes.values())
    nodes.clear()
    shutil.rmtree(W / "cluster", ignore_errors=True)


def after_gc(log):
    found = re.findall(r"Pause Young.*->(\d+)M", Path(log).read_text())
    return int(found[-1]) if found else 0


def cluster_run(data, security, version, count, partitions, rnd):
    """One measurement at the same traffic. Everything that a part of the cluster uses is for the same window."""
    rate, plan = Q["cluster"][data], plan_cluster()
    tls = security == "tls"
    bootstrap = ",".join(f"localhost:29{'3' if tls else '2'}0{i}" for i in (1, 2, 3))
    topic = f"c-{data}-{int(time.time())}"
    topics("localhost:29201", "--create", "--topic", topic, "--partitions", str(partitions), "--replication-factor", "3", "--config", "message.timestamp.type=LogAppendTime")
    started, counters = [], []
    try:
        start = int(time.time()) + (8 if MODE == "full" else 10)
        w0 = start + Q["live_warm"]
        w1 = w0 + Q["live_window"]
        producer, consumers, files, pinner, decoders = live("cluster", bootstrap, topic, partitions, version, count, data, "parse", rate, start, w0, w1,
                                                            plan["consumers"], flat(plan["writers"]), client=TLS / f"{security}.properties")
        started = [producer, *consumers]
        for i in (1, 2, 3):
            counters.append(subprocess.Popen(["java", "-Xmx128m", "-cp", str(W / "classes"), "Counters", str(19990 + i), f"{w0}000", f"{w1}000"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        b.children.extend(counters)
        parts = {**{k: [p] for k, p in nodes.items()}, "consumers": consumers, "producer": [producer]}
        disk = lambda: next((int(l.split()[9]) * 512 for l in open("/proc/diskstats") if l.split()[:2] == [str(os.major(W.stat().st_dev)), str(os.minor(W.stat().st_dev))]), 0)
        look = lambda: (time.time(), {k: sum(b.cpu_of_process(p.pid) for p in v) for k, v in parts.items()}, disk())
        time.sleep(max(0, w0 - time.time()))
        t0, before, disk0 = look()
        threads0 = b.snapshot([p.pid for p in consumers], pinner)
        time.sleep(max(0, w1 - 1 - time.time()))
        sockets = sh(["ss", "-Htnp", "state", "established"])
        connections = sum(len(re.findall(rf"pid={p.pid},", sockets)) for p in consumers)
        time.sleep(max(0, w1 - time.time()))
        t1, after, disk1 = look()
        threads1 = b.snapshot([p.pid for p in consumers], pinner)
        rss = {k: sum(int(Path(f"/proc/{p.pid}/statm").read_text().split()[1]) * 4096 for p in v) / 1048576 for k, v in parts.items()}
        check(producer, consumers, files)
        counts = [json.loads(c.communicate(timeout=30)[0]) for c in counters]
        seconds, size = t1 - t0, b.SIZE[data] / 1048576
        records = lambda f, t: b.at([[l[0], l[2]] for l in lines_of(f"{f}.out", "F")], t * 1000, 1)
        mib = sum(records(f, t1) - records(f, t0) for f in files) * size
        sent = lines_of(f"{W}/run/cluster-producer.out", "S")
        acknowledged = lambda t: b.at([[l[0], sum(l[3::3])] for l in sent], t * 1000, 1) * size
        ends = [min(lines_of(f"{f}.out", "L"), key=lambda l: abs(l[0] - t1 * 1000)) for f in files]
        done = sum(max(0, max(e[1 + p] if len(e) > 1 + p else -1 for e in ends)) for p in range(partitions)) * size
        cpu = {k: after[k] - before[k] for k in parts}
        every = sum(v for k, v in cpu.items() if k != "producer")
        keep(files, f"cluster-{topic}")
        late = [l[2] for l in (lines_of(f"{f}.out", "H")[0] for f in files)]
        return dict(mib_s=mib / seconds, written_mib_s=(acknowledged(t1) - acknowledged(t0)) / seconds, lag_s=(acknowledged(t1) - done) / rate, kept_up=mib / seconds >= 0.98 * rate and (acknowledged(t1) - done) / rate < 1,
                    p99_ms=max(late) / 1000, decoders=decoders, connections=connections, fetches_s=sum(c["FetchConsumer.count"] for c in counts) / Q["live_window"],
                    cpu_per_gib={k: v / (mib / 1024) for k, v in cpu.items()}, all_per_gib=every / (mib / 1024), rss_mib=rss,
                    heap_after_gc_mib={**{k: after_gc(W / "cluster" / f"{0 if k == 'controller' else k[-1]}.gc") for k in nodes}, "consumers": sum(after_gc(f"{f}.gc") for f in files)},
                    disk_mib_s=(disk1 - disk0) / 1048576 / seconds, **{f"{x}_cores": (threads1[x] - threads0[x]) / seconds for x in ("app", "dec", "net", "other")})
    finally:
        stop(started + counters)
        if started:
            pinner.ended.set()
        topics("localhost:29201", "--delete", "--topic", topic)


def cluster_measure(data, security, arm, version, count, partitions, rnd):
    if not b.time_for(Q["live_warm"] + Q["live_window"] + 40):
        return None
    entry = dict(part="cluster", round=rnd, data=data, security=security, arm=arm, version=version, consumers=count, partitions=partitions, target=Q["cluster"][data])
    return attempt(cluster_lines, entry, lambda: cluster_run(data, security, version, count, partitions, rnd))


def cluster_round(r):
    """
    Trunk gets as many consumers as it needs, and one partition for each. The new version gets one consumer, and as few
    partitions as it needs; and in a third arm one consumer and the partitions of trunk.
    """
    start_cluster()
    try:
        if r == 1:
            for data in Q["cluster"]:
                for n in Q["steps"]:
                    chosen[data, "trunk"] = n
                    x = cluster_measure(data, "plain", "search", "trunk", n, n, 0)
                    if x and x["ok"] and x["kept_up"]:
                        break
                for n in range(1, chosen[data, "trunk"] + 1):
                    chosen[data, "new"] = n
                    x = cluster_measure(data, "plain", "search", "new", 1, n, 0)
                    if x and x["ok"] and x["kept_up"]:
                        break
            b.notes.append("cluster: trunk needs " + ", ".join(f"{chosen[d, 'trunk']} consumers for {d}" for d in Q["cluster"]) + "; one new consumer needs " + ", ".join(f"{chosen[d, 'new']} partitions for {d}" for d in Q["cluster"]))
        cells = []
        for security in ("plain", "tls"):
            for data in Q["cluster"]:
                many, few = chosen[data, "trunk"], chosen[data, "new"]
                arms = [("trunk", "trunk", many, many), ("new", "new", 1, few)] + ([("new, partitions of trunk", "new", 1, many)] if few != many else [])
                cells += [(data, security, *arm) for arm in arms[r % len(arms):] + arms[:r % len(arms)]]
        for data, security, arm, version, count, partitions in cells if r % 2 else cells[::-1]:
            cluster_measure(data, security, arm, version, count, partitions, r)
    finally:
        stop_cluster()


def cluster_table():
    good = [x for x in cluster_lines if x["ok"] and x["round"]]
    if not good:
        return []
    out = ["## The whole cluster at the same traffic", "",
           "3 brokers, 1 controller, 3 replicas, logs on the disk. A producer writes at a fixed rate with acks=all while the consumers read. Every component has its own cores. CPU is in seconds for each GiB of records before compression. "
           "With TLS the clients use TLS, and the brokers among themselves do not. The producer is not part of \"all\".", "",
           "| data | security | MiB/s | arm | consumers | partitions | rounds kept up | CPU consumers | CPU broker 1 | broker 2 | broker 3 | controller | **CPU all** | producer |", "|---|---|--:|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    groups = list(dict.fromkeys((x["data"], x["security"], x["arm"]) for x in good))
    of = lambda g: [x for x in good if (x["data"], x["security"], x["arm"]) == g]
    for g in sorted(groups):
        x = of(g)
        each = lambda key, part: statistics.median(y[key][part] for y in x)
        out.append(f"| {g[0]} | {g[1]} | {x[0]['target']} | {g[2]} | {x[0]['consumers']} | {x[0]['partitions']} | {sum(y['kept_up'] for y in x)} of {len(x)} | " + " | ".join(f"{each('cpu_per_gib', k):.2f}" for k in ("consumers", "broker 1", "broker 2", "broker 3", "controller"))
                   + f" | **{middle(x, 'all_per_gib'):.2f}** | {each('cpu_per_gib', 'producer'):.2f} |")
    out += ["", "| data | security | arm | fetches/s | connections of consumers | consumers RSS MiB | consumers heap after GC MiB | brokers heap after GC MiB | controller heap MiB | p99 ms | behind, s | decoder threads | written MiB/s | disk MiB/s |", "|---|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    for g in sorted(groups):
        x = of(g)
        heap = lambda *ks: statistics.median(sum(y["heap_after_gc_mib"][k] for k in ks) for y in x)
        out.append(f"| {g[0]} | {g[1]} | {g[2]} | {middle(x, 'fetches_s'):.0f} | {middle(x, 'connections'):.0f} | {statistics.median(y['rss_mib']['consumers'] for y in x):.0f} | {heap('consumers'):.0f} | {heap('broker 1', 'broker 2', 'broker 3'):.0f} | {heap('controller'):.0f} | "
                   f"{middle(x, 'p99_ms'):.0f} | {middle(x, 'lag_s'):.2f} | {x[0]['decoders']} | {middle(x, 'written_mib_s'):.0f} | {middle(x, 'disk_mib_s'):.0f} |")
    return out + [""]


# ---- the traffic goes up and back

def burst_run(low, high, version, options):
    before, during, after = Q["phases"]
    topic, partitions = f"burst-{int(time.time())}", 24
    keep_bytes = (20 << 30 if MODE == "full" else 1 << 30) // partitions
    topics(b.BS, "--create", "--topic", topic, "--partitions", str(partitions), "--replication-factor", "1", "--config", "message.timestamp.type=LogAppendTime",
           "--config", f"retention.bytes={keep_bytes}", "--config", f"segment.bytes={64 << 20}", "--config", "file.delete.delay.ms=1000")
    started = []
    try:
        pool = b.cores["consumer"]
        k = 3 if len(pool) >= 10 else 1
        start = int(time.time()) + 10
        end = start + before + during + after
        producer, consumers, files, pinner, decoders = live("burst", b.BS, topic, partitions, version, 1, "lz4", "parse", f"{low}x{before},{high}x{during},{low}", start, start + before // 3, end,
                                                            pool[:-k], flat(pool[-k:]), options=options)
        started = [producer, *consumers]
        for p in started:
            p.wait(timeout=end - time.time() + 60)
        check(producer, consumers, files, expect_gaps=True)
        out, size = f"{files[0]}.out", b.SIZE["lz4"] / 1048576
        f = [[l[0], l[8]] for l in lines_of(out, "F")]
        s = [[l[0], sum(l[3::3])] for l in lines_of(f"{W}/run/burst-producer.out", "S")]
        done = [[l[0], sum(max(0, x) for x in l[1:])] for l in lines_of(out, "L")]
        m = lines_of(out, "M")
        log = Path(f"{files[0]}.gc").read_text()
        born = lines_of(out, "BORN")[0][0] / 1000                       # the clock of the log begins here
        gc = [(float(x[1]) + born - start, int(x[2]), float(x[3])) for x in re.finditer(r"^\[([\d.]+)s\].*GC\(\d+\) Pause .*->(\d+)M\(\d+M\) ([\d.]+)ms$", log, re.M)]
        rows, when = [], range(start + 1, end)
        for t in when:
            ms = t * 1000
            written, read = b.at(s, ms, 1) * size, b.at(done, ms, 1) * size
            rows.append(dict(t=t - start, written=round(written), read=round(read), rss=round(b.at(f, ms, 1) / 1048576)))
        speed = lambda a, z, key: (rows[z - 2][key] - rows[a][key]) / (z - 2 - a)
        behind = [(x["t"], x["written"] - x["read"]) for x in rows]
        caught = next((t for t, lag in behind if t > before + during and lag < low), None)
        part = lambda a, z, column: max((x[column] for x in gc if a <= x[0] < z), default=0)
        gap = lambda a, z: max((x[1] for x in m if a <= x[0] / 1000 - start < z), default=0)
        keep(files, topic)
        return dict(decoders=decoders, read_low=speed(before // 3, before, "read"), written_high=speed(before, before + during, "written"), read_high=speed(before, before + during, "read"),
                    read_after=speed(before + during, before + during + after // 2, "read"), most_behind_mib=max(lag for _, lag in behind), caught_up_after_s=caught and caught - before - during,
                    heap_low_mib=part(before // 3, before, 1), heap_high_mib=part(before, before + during, 1), heap_after_mib=part(before + during, before + during + after, 1),
                    gc_longest_low=part(before // 3, before, 2), gc_longest_high=part(before, before + during, 2), gc_longest_after=part(before + during, before + during + after, 2),
                    poll_gap_low_ms=gap(before // 3, before), poll_gap_high_ms=gap(before, before + during), assigned=m[-1][2], revoked=m[-1][3], lost=m[-1][4], deleted_records=lines_of(out, "G")[0][0], seconds=rows)
    finally:
        stop(started)
        if started:
            pinner.ended.set()
        topics(b.BS, "--delete", "--topic", topic)


def burst_round(r):
    arms = [("trunk", "trunk", []), ("new, 160", "new", ["-Dc3x.customRecordOverhead=160"]), ("new, 671", "new", ["-Dc3x.customRecordOverhead=671"])]
    for low, high in Q["bursts"]:
        for arm, version, options in arms if r % 2 else arms[::-1]:
            if b.time_for(sum(Q["phases"]) + 60):
                attempt(burst_lines, dict(part="burst", round=r, low=low, high=high, arm=arm, version=version), lambda: burst_run(low, high, version, options))


def burst_table():
    good = [x for x in burst_lines if x["ok"]]
    if not good:
        return []
    before, during, after = Q["phases"]
    out = ["## The traffic goes to three times as much and back", "",
           f"1 KiB with LZ4, parsed by a custom deserializer, one consumer, 24 partitions, a producer writes: low for {before} s, high for {during} s, low for {after} s. \"Caught up\" is the time from the end of the high traffic until less than a second of records waits. "
           "A consumer that stays in its group is assigned once, and never revoked or lost.", "",
           "| MiB/s | arm | rounds | read while high MiB/s | read after it MiB/s | most behind GiB | caught up after s | most heap after a GC MiB, low / high / after | longest GC pause ms, low / high / after | longest time between polls ms, low / high | assigned / revoked / lost |", "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    for low, high, arm in dict.fromkeys((x["low"], x["high"], x["arm"]) for x in good):
        x = [y for y in good if (y["low"], y["high"], y["arm"]) == (low, high, arm)]
        m = lambda key: middle(x, key)
        caught = [y["caught_up_after_s"] for y in x]
        out.append(f"| {low} to {high} | {arm} | {len(x)} | {m('read_high'):.0f} | {m('read_after'):.0f} | {m('most_behind_mib') / 1024:.1f} | {'not' if None in caught else f'{statistics.median(caught):.0f}'} | {m('heap_low_mib'):.0f} / {m('heap_high_mib'):.0f} / {m('heap_after_mib'):.0f} | "
                   f"{m('gc_longest_low'):.0f} / {m('gc_longest_high'):.0f} / {m('gc_longest_after'):.0f} | {m('poll_gap_low_ms'):.0f} / {m('poll_gap_high_ms'):.0f} | " + " / ".join(f"{max(y[k] for y in x):.0f}" for k in ("assigned", "revoked", "lost")) + " |")
    return out + [""]


# ---- the group coordinator

def members_run(count, group_size):
    """Consumers that only send heartbeats. What the broker uses without them is taken off."""
    topic, partitions = f"members-{int(time.time())}", count if group_size == count else group_size
    topics(b.BS, "--create", "--topic", topic, "--partitions", str(partitions), "--replication-factor", "1")
    expected = partitions * (count // group_size)
    processes = 4 if MODE == "full" else 2
    each, started, files = count // processes, [], []
    try:
        time.sleep(5)
        idle0, cpu0 = time.time(), b.cpu_of_process(b.broker.pid)
        time.sleep(Q["settle"] // 3)
        idle = (b.cpu_of_process(b.broker.pid) - cpu0) / (time.time() - idle0)
        joined = time.time()
        for i in range(processes):
            files.append(W / "run" / f"members-{i}.out")
            started.append(subprocess.Popen(b.java("trunk", 4096 if MODE == "full" else 512, "-Dx=x", f"Members {b.BS} {topic} {topic} {i * each} {each} {group_size} 8", cpus=flat(b.cores["consumer"])),
                                            stdin=subprocess.PIPE, stdout=open(files[-1], "w"), stderr=open(str(files[-1])[:-3] + "err", "w"), text=True))
        b.children.extend(started)

        def now():
            """Consumers that are there, and the partitions that they have, by the last line of each process."""
            last = []
            for f in files:
                with open(f, "rb") as file:
                    file.seek(max(0, file.seek(0, 2) - 200))
                    found = [l.split() for l in file.read().decode().split("\n")[:-1] if l.startswith("A ")]
                last.append([int(x) for x in found[-1][1:]] if found else [0, 0, 0, 0])
            return sum(l[1] for l in last), sum(l[2] for l in last)

        def until(members, limit):
            """The time at which the members had all partitions, and kept them for 5 seconds."""
            since, stop_at = None, time.time() + limit
            while time.time() < stop_at:
                if any(p.poll() is not None for p in started):
                    raise RuntimeError("a process ended: " + "".join(Path(str(f)[:-3] + "err").read_text()[:800] for f in files))
                good = now() == (members, expected)
                since = (since or time.time()) if good else None
                if since and time.time() - since > 5:
                    return since
                time.sleep(0.1)
            raise RuntimeError(f"not settled after {limit} s: {now()}, not {(members, expected)}")

        settled = until(each * processes, 240)
        t0 = int(time.time()) + 3
        t1 = t0 + Q["settle"]
        counters = subprocess.Popen(["java", "-Xmx256m", "-cp", str(W / "classes"), "Counters", b.JMX, f"{t0}000", f"{t1}000"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        b.children.append(counters)
        time.sleep(max(0, t0 - time.time()))
        c0 = b.cpu_of_process(b.broker.pid)
        time.sleep(max(0, t1 - time.time()))
        used = (b.cpu_of_process(b.broker.pid) - c0) / (t1 - t0)
        counts = json.loads(counters.communicate(timeout=30)[0])
        b.children.remove(counters)
        leaving = len([i for i in range(each * processes) if i % 10 == 0])
        left, c1 = time.time(), b.cpu_of_process(b.broker.pid)
        for p in started:
            p.stdin.write("leave\n")
            p.stdin.flush()
        again = until(each * processes - leaving, 180)
        spent = b.cpu_of_process(b.broker.pid) - c1 - idle * (time.time() - left)
        return dict(partitions=partitions, groups=count // group_size, join_s=settled - joined, idle_cores=idle, broker_cores=used - idle, heartbeats_s=counts["ConsumerGroupHeartbeat.count"] / (t1 - t0),
                    connections=counts["connections.max"], leaving=leaving, rebalance_s=again - left, rebalance_cpu_s=spent, broker_rss_mib=int(Path(f"/proc/{b.broker.pid}/statm").read_text().split()[1]) * 4096 / 1048576)
    finally:
        for p in started:
            p.kill()
        stop(started)
        topics(b.BS, "--delete", "--topic", topic)
        time.sleep(3)


def members_round(r):
    cells = [(n, size) for n in Q["members"] for size in (n, 10)]
    for count, size in cells if r % 2 else cells[::-1]:
        if b.time_for(Q["settle"] + 240):
            attempt(member_lines, dict(part="coordinator", round=r, members=count, group_size=size), lambda: members_run(count, size))


def members_table():
    good = [x for x in member_lines if x["ok"]]
    if not good:
        return []
    out = ["## The group coordinator", "", "Consumers of trunk that only send heartbeats, and read nothing. One broker, which is the coordinator of all groups. The CPU is without what the broker uses for the same partitions when nobody is there. "
           "Joining has the time that the clients need to start. Then a tenth of the consumers leaves, and the time is until the others have all partitions.", "",
           "| consumers | groups | partitions of the topic | rounds | heartbeats/s | broker cores used | connections | all joined after s | rebalance s | broker CPU s of the rebalance |", "|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    for n, size in dict.fromkeys((x["members"], x["group_size"]) for x in good):
        x = [y for y in good if (y["members"], y["group_size"]) == (n, size)]
        m = lambda key: middle(x, key)
        out.append(f"| {n} | {x[0]['groups']} | {x[0]['partitions']} | {len(x)} | {m('heartbeats_s'):.0f} | {m('broker_cores'):.2f} | {m('connections'):.0f} | {m('join_s'):.1f} | {m('rebalance_s'):.1f} | {m('rebalance_cpu_s'):.1f} |")
    return out + [""]


def failed():
    bad = [x for x in cluster_lines + burst_lines + member_lines if not x["ok"]]
    return ["## Failed", "", *(f"- {json.dumps({k: v for k, v in x.items() if k != 'error'})}: {x['error'][:400]}" for x in bad), ""] if bad else []


def work():
    b.setup((("lz4", 24), ("small", 24)))
    keys()
    for r in range(1, Q["rounds"] + 1):
        for part, rounds in ((heap_round, Q["rounds"]), (cluster_round, Q["rounds"]), (burst_round, Q["burst_rounds"]), (members_round, Q["members_rounds"])):
            if r <= rounds:
                say(f"{part.__name__} {r} starts")
                part(r)
    if MODE == "trial" and failed():
        raise RuntimeError("a measurement failed")


b.more_tables += [heap_table, cluster_table, burst_table, members_table, failed]
b.main(work, "Heap, cluster, burst and coordinator")
