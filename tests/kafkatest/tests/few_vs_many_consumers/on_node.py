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

"""
The part of the measurement that runs on the nodes, with the Python of the image and nothing else.

    on_node.py build <spec.json>    makes one directory of client classes for each version
    on_node.py run <spec.json>      runs the consumers of one cell and measures them
    on_node.py probe <spec.json>    measures processes that already run (the broker)

Each command prints nothing but its result, one line of JSON.
"""

import glob
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time

TICK = os.sysconf("SC_CLK_TCK")
SOURCES = "clients/src/main/java/"


# ---- one directory of classes for each version

def changed_files(patch):
    """The files that a patch changes, adds or deletes."""
    with open(patch) as f:
        files = set(re.findall(r"^diff --git a/(\S+) b/\S+$", f.read(), re.MULTILINE))
    other = [f for f in files if not f.startswith(SOURCES) or not f.endswith(".java")]
    if other or not files:
        raise SystemExit("%s must change files of %s and nothing else, but has %s" % (patch, SOURCES, sorted(other)))
    return files


def build(spec):
    """
    Compiles, for every version, the files that any of the patches touches, with the same compiler and options. So the
    unchanged version is built in the same way as the others. The directory comes before the jar of the branch in the
    class path. A patch that does not apply or compile stops the test here.
    """
    home, out = spec["home"], spec["out"]
    jars = [j for j in glob.glob(home + "/clients/build/libs/kafka-clients-*.jar")
            if not re.search(r"-(test|test-fixtures|sources|javadoc|test-sources)\.jar$", j)]
    if len(jars) != 1:
        raise SystemExit("expected one jar of the clients, found %s" % jars)
    libs = sorted(j for j in glob.glob(home + "/core/build/dependant-libs-*/*.jar")
                  if not os.path.basename(j).startswith("kafka"))
    # Without it the warnings and errors of the consumers are lost.
    libs += glob.glob(home + "/tools/build/dependant-libs-*/log4j-slf4j-impl-*.jar")
    patches = {v: d["patch"] and os.path.join(spec["patches"], d["patch"]) for v, d in spec["versions"].items()}
    union = sorted(set().union(*[changed_files(p) for p in patches.values() if p]))
    result = {}
    for version, patch in patches.items():
        source, classes = "%s/%s/source" % (out, version), "%s/%s/classes" % (out, version)
        os.makedirs(classes)
        for f in union:
            if os.path.exists("%s/%s" % (home, f)):      # a file that a patch adds is not there
                os.makedirs(os.path.dirname("%s/%s" % (source, f)), exist_ok=True)
                shutil.copy("%s/%s" % (home, f), "%s/%s" % (source, f))
        if patch:
            subprocess.run(["git", "apply", patch], cwd=source, check=True, stdout=sys.stderr)
            # Inside of a repository git skips files without an error.
            same = [f for f in changed_files(patch) if read("%s/%s" % (home, f)) == read("%s/%s" % (source, f))]
            if same:
                raise SystemExit("%s was not applied to %s" % (patch, same))
        files = [f for f in union if os.path.exists("%s/%s" % (source, f))]
        # Files that this version does not have, because another one adds them, are not compiled.
        subprocess.run(["javac", "-proc:none", "-nowarn", "--release", "11", "-g", "-cp", ":".join(jars + libs), "-d", classes]
                       + ["%s/%s" % (source, f) for f in files], check=True, stdout=sys.stderr)
        digest = hashlib.sha256()
        for f in files:
            with open("%s/%s" % (source, f), "rb") as g:
                digest.update(f.encode() + b"\0" + g.read())
        result[version] = {"classpath": ":".join([classes, out + "/bench"] + jars + libs), "classes": classes + "/",
                           "sources_sha256": digest.hexdigest(),
                           "class": files[0][len(SOURCES):-len(".java")].replace("/", ".")}
    os.makedirs(out + "/bench")
    subprocess.run(["javac", "-proc:none", "-nowarn", "-cp", ":".join(jars + libs), "-d", out + "/bench"]
                   + glob.glob(os.path.dirname(os.path.abspath(__file__)) + "/*.java"), check=True, stdout=sys.stderr)
    return result


# ---- what the kernel counts

def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def cpu_seconds(path):
    s = read(path)
    if not s:
        return None
    f = s[s.rindex(")") + 2:].split()
    return s[s.index("(") + 1:s.rindex(")")], (int(f[11]) + int(f[12])) / TICK


def cpus_now(cpus):
    """Of these CPUs together: seconds of programs and of the kernel for them, of interrupts, and stolen ones."""
    programs = interrupts = stolen = 0
    names = {"cpu%d" % c for c in cpus}
    for line in read("/proc/stat").splitlines():
        f = line.split()
        if f and f[0] in names:
            v = [int(x) / TICK for x in f[1:9]]       # user nice system idle iowait irq softirq steal
            programs, interrupts, stolen = programs + v[0] + v[1] + v[2], interrupts + v[5] + v[6], stolen + v[7]
    return [programs, interrupts, stolen]


def snapshot(pids, cpus):
    s = {"time": time.time(), "cpus": cpus_now(cpus), "processes": {}}
    for pid in pids:
        total, threads = cpu_seconds("/proc/%d/stat" % pid), {}
        try:
            for t in os.listdir("/proc/%d/task" % pid):
                thread = cpu_seconds("/proc/%d/task/%s/stat" % (pid, t))
                if thread:
                    threads[t] = thread
        except OSError:
            pass
        disk = re.search(r"^read_bytes: (\d+)", read("/proc/%d/io" % pid), re.MULTILINE)
        s["processes"][pid] = {"cpu": total and total[1], "threads": threads, "disk_read": disk and int(disk.group(1))}
    return s


def received(port):
    """{local address: received bytes} of the connections of this node to the port of the broker."""
    if not port:
        return {}
    out = subprocess.run(["ss", "-HtniO", "state", "established", "( dport = :%d )" % port],
                         stdout=subprocess.PIPE, universal_newlines=True, check=True).stdout
    found = {}
    for line in out.splitlines():
        count = re.search(r"bytes_received:(\d+)", line)       # not there before the first byte
        found[line.split()[2]] = int(count.group(1)) if count else 0
    return found


def measure(w0, w1, pids, cpus, port=None):
    """Two snapshots, at w0 and at w1, and once a second between them the counters of the CPUs."""
    time.sleep(max(0, w0 - 1 - time.time()))
    before = received(port)
    time.sleep(max(0, w0 - time.time()))
    start, seconds = snapshot(pids, cpus), []
    for s in range(1, w1 - w0):
        time.sleep(max(0, w0 + s - time.time()))
        seconds.append([round(x, 2) for x in cpus_now(cpus)])
    time.sleep(max(0, w1 - time.time()))
    end = snapshot(pids, cpus)
    after = received(port)
    connections = {address: count - before.get(address, 0) for address, count in after.items()}
    memory = {}                        # reading it stops the process for a moment, so it comes after the window
    for pid in pids:
        rss = re.search(r"^Rss:\s+(\d+)", read("/proc/%d/smaps_rollup" % pid), re.MULTILINE)
        memory[pid] = rss and int(rss.group(1)) * 1024
    return {"start": start, "end": end, "seconds": seconds, "connections": connections, "rss": memory}


# ---- one cell

def run(spec):
    """Starts the consumers, each bound to its CPUs, measures them from w0 to w1 and waits for their end."""
    base, processes, files = spec["base"], [], []
    os.makedirs(os.path.dirname(base), exist_ok=True)
    for i, cpus in enumerate(spec["consumers"]):
        out, err = open("%s.%d.out" % (base, i), "w"), open("%s.%d.err" % (base, i), "w")
        files += [out, err]
        processes.append(subprocess.Popen(["taskset", "-c", ",".join(map(str, cpus))] + spec["command"], stdout=out, stderr=err))
    try:
        # taskset replaces itself with java, so these are the processes of the consumers.
        result = measure(spec["w0"], spec["w1"], [p.pid for p in processes], sum(spec["consumers"], []), spec["port"])
        codes = []
        for p in processes:
            try:
                codes.append(p.wait(timeout=max(1, spec["w1"] + 60 - time.time())))
            except subprocess.TimeoutExpired:
                codes.append("did not end")
    finally:
        for p in processes:
            if p.poll() is None:
                p.kill()
                p.wait()
        for f in files:
            f.close()
    result["exit_codes"] = codes
    result["output"] = [read("%s.%d.out" % (base, i)).splitlines() for i in range(len(processes))]
    result["errors"] = [read("%s.%d.err" % (base, i))[-2000:] for i in range(len(processes))]
    return result


def probe(spec):
    return measure(spec["w0"], spec["w1"], spec["pids"], spec["cpus"])


if __name__ == "__main__":
    with open(sys.argv[2]) as spec_file:
        print(json.dumps({"build": build, "run": run, "probe": probe}[sys.argv[1]](json.load(spec_file))))
