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
The rules of the measurement and the numbers that come out of it. Only the standard library, no ducktape.

    python3 analysis.py <summary.json> ...

combines the jobs, three for each kind of test and data set. A job is one machine, so the jobs, not the rounds, are
what must agree.
"""

import json
import re
import statistics
import sys

GIB = 2.0 ** 30

# These limits were written before the first measurement. None of them looks at the cost of a run.
RULES = {
    # A run is void, and repeated once, if ...
    "void_steal_share": 0.01,           # the hypervisor took more than this share of the time of the CPUs of a role
    "void_other_programs_share": 0.03,  # other programs used more than this share of the CPUs of a role
    "void_disk_read_share": 0.01,       # the broker read more than this share of the delivered bytes from the disk
    "void_jit_share": 0.10,             # the compiler threads used more than this share of the CPU time of the clients
    "void_settle_seconds": 10,          # the group got its last assignment less than this before the window
    # A run stays, but is marked, if ...
    "flag_jit_share": 0.03,
    "flag_broker_busy_share": 0.80,
    # A cell is not compared if its median rate is below this share of the target.
    "target_held_share": 0.97,
    # The control job says "stop, ask for a dedicated machine" if one of these is true. They are about two cells
    # that are the same version and layout: the difference of their cost in the same round.
    "stop_sd": 0.05,
    "stop_median": 0.03,
    "stop_void_share": 0.20,
    "stop_min_pairs": 8,
    # A job says something about two cells only with this many rounds in which both are valid.
    "job_min_pairs": 4,
    # A connection of a consumer is one for fetches if it received more than this share of all bytes.
    "fetch_connection_share": 0.001,
    # CLAIMS: how much less CPU time, and how many jobs must agree.
    "worth_it": 0.10,
    "jobs": 3,
}

# What the measurement is to show about one_new, one consumer of the new version with one connection for fetches to
# each broker, against many_old, one consumer of the old version for each CPU. Written before the first measurement.
# Each claim is shown only if every one of the three jobs says "yes".
CLAIMS = {
    # test_compare_*, at the same rate
    "cpu": "clients and broker together use at least 10% less CPU time for each GiB, more than the noise of the job",
    "one_fetch_connection": "the one consumer has one connection for fetches",
    "connections": "not more connections for fetches, and not more connections in total",
    "fetches": "not more fetches in a second",
    "broker_cpu": "the broker does not use more CPU time for each GiB",
    # test_unlimited_*
    "throughput": "without a limit, the throughput is not lower",
}


# ---- which CPU does what

def parse_cpus(text):
    cpus = []
    for part in text.strip().split(","):
        a, _, b = part.partition("-")
        cpus += range(int(a), int(b or a) + 1)
    return cpus


def read_topology(root="/sys/devices/system/cpu"):
    """[[[cpu, ...] of a physical core, ...] of a last level cache, ...]"""
    def read(path):
        with open(root + "/" + path) as f:
            return f.read()

    caches = {}
    for cpu in parse_cpus(read("online")):
        core = tuple(parse_cpus(read("cpu%d/topology/thread_siblings_list" % cpu)))
        try:
            cache = tuple(parse_cpus(read("cpu%d/cache/index3/shared_cpu_list" % cpu)))
        except OSError:
            cache = ("package", read("cpu%d/topology/physical_package_id" % cpu).strip())
        caches.setdefault(cache, set()).add(core)
    return sorted([sorted(list(c) for c in cores) for cores in caches.values()])


def cpu_plan(topology, client_cpus=4):
    """
    Whole physical cores for each role: the first ones for the test and its tools, because the first CPU of a machine
    often serves its interrupts, and the last ones for the consumers, which so share no cache of the last level with
    the broker if the machine has two. What is left stays idle, for the programs of the host that nobody can bind.
    """
    if sum(len(cache) for cache in topology) < 3:       # only for a trial: share cores between the roles
        topology = [[[cpu] for core in cache for cpu in core] for cache in topology]
    cores = [core for cache in topology for core in cache]
    threads = len(cores[0])
    clients = max(1, client_cpus // threads)
    if len(cores) >= 8 + clients:
        rest, broker, full = 2, 4, True
    else:
        rest, full = 1, False
        clients = min(clients, max(1, len(cores) // 2))
        broker = max(1, len(cores) - rest - clients)
    if rest + broker + clients > len(cores):
        raise ValueError("%d physical cores are too few" % len(cores))

    def flat(some):
        return sorted(cpu for core in some for cpu in core)

    mine, others = cores[-clients:], cores[:rest + broker]
    shared = any(any(c in cache for c in mine) and any(c in cache for c in others) for cache in topology)
    return {"rest": flat(cores[:rest]), "broker": flat(cores[rest:rest + broker]), "clients": flat(cores[-clients:]),
            "idle": flat(cores[rest + broker:-clients]), "threads_per_core": threads,
            "clients_have_own_cache": not shared,
            # A small machine is good enough to try the test, not to believe its numbers.
            "good_for_conclusions": full}


# ---- one run

def bytes_at(ticks, seconds):
    """The delivered bytes at a time, from the lines of each second."""
    ms = seconds * 1000
    for (t0, b0), (t1, b1) in zip(ticks, ticks[1:]):
        if t0 <= ms <= t1:
            return b0 + (b1 - b0) * (ms - t0) / (t1 - t0)
    raise ValueError("the consumer printed nothing around %s" % seconds)


def thread_group(name):
    for pattern, group in (("app$", "application"), ("consumer_backgr", "background"), ("consumer-fetch", "fetch"),
                           (r"C\d Compiler", "jit"), ("G1 |GC Thread|VM Thread|VM Periodic", "gc and vm")):
        if re.match(pattern, name):
            return group
    return "other"


def used(measured):
    """What the processes and the CPUs of a role did between the two snapshots."""
    start, end = measured["start"], measured["end"]
    cpu, disk, groups = 0.0, 0, {}
    for pid, a in start["processes"].items():
        b = end["processes"][pid]
        cpu += b["cpu"] - a["cpu"]
        disk = None if disk is None or a["disk_read"] is None else disk + b["disk_read"] - a["disk_read"]
        for tid, (name, seconds) in b["threads"].items():
            group = thread_group(name)
            groups[group] = groups.get(group, 0.0) + seconds - a["threads"].get(tid, [name, 0.0])[1]
    groups["ended"] = cpu - sum(groups.values())      # threads that were gone at the end
    programs, interrupts, stolen = [y - x for x, y in zip(start["cpus"], end["cpus"])]
    return {"seconds": end["time"] - start["time"], "cpu": cpu, "disk": disk, "groups": groups,
            "programs": programs, "interrupts": interrupts, "stolen": stolen}


def evaluate(client, broker, cell):
    """
    One run: cost, rate, and what disturbed it. cell has w0, consumers (lists of CPUs), broker_cpus, partitions, rate
    (MiB/s, 0 without a limit) and classes (the directory of the version).

    "errors" are wrong results: the test fails. "void" are disturbances: the run is repeated.
    """
    errors = ["exit code %s: %s" % (c, e[-300:]) for c, e in zip(client["exit_codes"], client["errors"]) if c != 0]
    ticks, settled, partitions, fetches = [], 0, 0, 0
    decoders, connection_threads = [], []
    heap, buffered_mean, buffered_max = 0, 0, 0        # sums over the consumers; None if a version does not tell
    for cpus, lines in zip(cell["consumers"], client["output"]):
        code = [line.split() for line in lines if line.startswith("CODE ")]
        if not code or code[0][1] != cell["classes"] or int(code[0][2]) != len(cpus):
            errors.append("runs other code or on other CPUs than expected: %s" % code)
        threads = [line.split() for line in lines if line.startswith("THREADS ")]
        if threads:
            decoders.append(int(threads[0][1]))
            connection_threads.append(int(threads[0][2]))
        done = [line.split() for line in lines if line.startswith("DONE ")]
        if done and (done[0][1] != "0" or done[0][3] != "0"):
            errors.append("wrong records: %s" % done[0])
        if not done and not errors:
            errors.append("did not end in order")
        t = [[int(x) for x in line.split()[1:]] for line in lines if line.startswith("T ")]
        ticks.append([(x[0], x[2]) for x in t])
        if t:
            settled, partitions = max(settled, t[-1][4]), partitions + t[-1][3]
            inside = [x for x in t if client["start"]["time"] * 1000 <= x[0] <= client["end"]["time"] * 1000]
            fetches += (inside[-1][5] - inside[0][5]) / (len(inside) - 1.0) if len(inside) > 1 else 0
            if inside:
                heap += max(x[6] for x in inside)
                if buffered_mean is None or min(x[8] for x in inside) < 0:
                    buffered_mean = buffered_max = None
                else:
                    buffered_mean += statistics.mean(x[7] for x in inside)
                    buffered_max += max(x[8] for x in inside)
    if errors:
        return {"errors": errors, "void": [], "flags": []}

    c, b = used(client), used(broker)
    delivered = sum(bytes_at(t, client["end"]["time"]) - bytes_at(t, client["start"]["time"]) for t in ticks)
    gib_s = delivered / GIB / c["seconds"]
    if delivered <= 0:
        return {"errors": ["no records in the window"], "void": [], "flags": []}
    capacity = {"clients": c["seconds"] * len(sum(cell["consumers"], [])), "broker": b["seconds"] * len(cell["broker_cpus"])}
    r = {"mib_s": gib_s * 1024,
         "client_s_gib": c["cpu"] / c["seconds"] / gib_s,
         "broker_s_gib": b["cpu"] / b["seconds"] / gib_s,
         "client_cores": c["cpu"] / c["seconds"], "broker_cores": b["cpu"] / b["seconds"],
         "client_threads_s_gib": {k: v / c["seconds"] / gib_s for k, v in sorted(c["groups"].items())},
         "jit_share": c["groups"].get("jit", 0.0) / c["cpu"],
         "disk_read_bytes": b["disk"], "rss_bytes": sum(v or 0 for v in client["rss"].values()),
         "heap_peak_bytes": heap, "buffered_mean_bytes": buffered_mean, "buffered_max_bytes": buffered_max,
         # Of each consumer, as counted while it ran. A version without such threads has 0.
         "decoder_threads": max(decoders, default=0), "connection_threads": max(connection_threads, default=0),
         "connections": len(client["connections"]),
         "fetch_connections": sum(x > RULES["fetch_connection_share"] * sum(client["connections"].values())
                                  for x in client["connections"].values()), "fetches_s": fetches, "steal_share": {}, "other_programs_share": {},
         "interrupts_share": {}, "errors": [], "void": [], "flags": []}
    r["total_s_gib"] = r["client_s_gib"] + r["broker_s_gib"]
    r["total_without_jit_s_gib"] = r["total_s_gib"] - r["client_threads_s_gib"].get("jit", 0.0)
    for role, u in (("clients", c), ("broker", b)):
        # Interrupts are not in "other programs": they are mostly the network traffic of the run itself.
        r["steal_share"][role] = u["stolen"] / capacity[role]
        r["other_programs_share"][role] = (u["programs"] - u["cpu"]) / capacity[role]
        r["interrupts_share"][role] = u["interrupts"] / capacity[role]
        if r["steal_share"][role] > RULES["void_steal_share"]:
            r["void"].append("steal on the CPUs of the " + role)
        if r["other_programs_share"][role] > RULES["void_other_programs_share"]:
            r["void"].append("other programs on the CPUs of the " + role)
    if b["disk"] is None:
        r["void"].append("disk reads unknown")
    elif b["disk"] > RULES["void_disk_read_share"] * delivered:
        r["void"].append("disk reads")
    if r["jit_share"] > RULES["void_jit_share"]:
        r["void"].append("jit")
    elif r["jit_share"] > RULES["flag_jit_share"]:
        r["flags"].append("jit")
    if partitions != cell["partitions"] or settled > (cell["w0"] - RULES["void_settle_seconds"]) * 1000:
        r["void"].append("group not settled")
    if r["broker_cores"] > RULES["flag_broker_busy_share"] * len(cell["broker_cpus"]):
        r["flags"].append("broker busy")
    if cell["rate"]:
        r["target_share"] = r["mib_s"] / cell["rate"]
    return r


# ---- one job

def valid(runs):
    """{cell: {round: result}} of the runs that count."""
    out = {}
    for run in runs:
        if run["round"] and not run["result"]["void"] and not run["result"]["errors"]:
            out.setdefault(run["cell"], {})[run["round"]] = run["result"]
    return out


def ratios(cells, a, b, key="total_s_gib"):
    """cost of a / cost of b, for each round in which both are valid."""
    x, y = cells.get(a, {}), cells.get(b, {})
    return [x[r][key] / y[r][key] for r in sorted(set(x) & set(y))]


def void_counts(runs):
    counts = {}
    for run in runs:
        c = counts.setdefault(run["cell"], {"runs": 0, "void": 0, "reasons": {}})
        c["runs"] += 1
        c["void"] += bool(run["result"]["void"])
        for reason in run["result"]["void"]:
            c["reasons"][reason] = c["reasons"].get(reason, 0) + 1
    return counts


def held(cells, name):
    """Was the target rate held? A run without a limit has none."""
    shares = [r["target_share"] for r in cells.get(name, {}).values() if "target_share" in r]
    return not shares or statistics.median(shares) >= RULES["target_held_share"]


def control(runs, first, again):
    """Is this kind of machine quiet enough? Both cells are the same version in the same layout."""
    cells = valid(runs)
    d = [x - 1 for x in ratios(cells, again, first)]
    pair = [r for r in runs if r["cell"] in (first, again) and r["round"]]
    void = sum(bool(r["result"]["void"]) for r in pair) / float(len(pair)) if pair else 1.0
    stop = []
    if len(d) < RULES["stop_min_pairs"]:
        stop.append("only %d valid pairs" % len(d))
    if len(d) > 1 and statistics.stdev(d) > RULES["stop_sd"]:
        stop.append("the differences spread too much")
    if d and abs(statistics.median(d)) > RULES["stop_median"]:
        stop.append("two equal cells differ")
    if void > RULES["stop_void_share"]:
        stop.append("too many void runs")
    if d and not (held(cells, first) and held(cells, again)):
        stop.append("the target rate was not held")
    return {"decision": "stop, ask for a dedicated machine" if stop else "go on", "reasons": stop, "pairs": len(d),
            "sd": statistics.stdev(d) if len(d) > 1 else None, "median": statistics.median(d) if d else None,
            "differences": d, "void_share": void}


def difference(cells, a, b, first, again, key):
    """
    a / b in this job, for each round, and their median. Only a difference that is larger than the largest one between
    the two equal cells in any round of this job is "lower" or "higher".
    """
    x, same = ratios(cells, a, b, key), [abs(y - 1) for y in ratios(cells, again, first, key)]
    d = {"ratios": x, "ratio": statistics.median(x) if x else None, "noise": max(same) if same else None}
    if min(len(x), len(same)) < RULES["job_min_pairs"]:
        d["outcome"] = "too few valid rounds"
    elif not (held(cells, a) and held(cells, b)):
        d["outcome"] = "target not held"
    elif abs(d["ratio"] - 1) <= d["noise"]:
        d["outcome"] = "unclear"
    else:
        d["outcome"] = "lower" if d["ratio"] < 1 else "higher"
    return d


def compare(runs, pairs, first, again):
    """{"a / b": {quantity: difference}} for each pair (a, b)."""
    cells = valid(runs)
    return {"%s / %s" % (a, b): {key: difference(cells, a, b, first, again, key)
                                 for key in ("total_s_gib", "total_without_jit_s_gib", "client_s_gib", "broker_s_gib", "fetches_s", "mib_s")}
            for a, b in pairs}


def claims(runs, limited, first, again, new="one_new"):
    """What this job says to each of the CLAIMS: "yes", "no", or "unclear"."""
    cells = valid(runs)

    def at_most(key, limit=1.0, sign=1):
        """a / b is at most the limit; above it, it is a "no" only outside of the noise."""
        d = difference(cells, new, first, first, again, key)
        if d["outcome"] in ("too few valid rounds", "target not held"):
            return "unclear"
        if sign * d["ratio"] <= sign * limit:
            return "yes" if limit == 1.0 or d["outcome"] != "unclear" else "unclear"
        return "unclear" if limit == 1.0 and d["outcome"] == "unclear" else "no"

    if not limited:
        return {"throughput": at_most("mib_s", sign=-1)}
    out = {"cpu": at_most("total_s_gib", 1 - RULES["worth_it"]), "fetches": at_most("fetches_s"), "broker_cpu": at_most("broker_s_gib")}
    mine, others = list(cells.get(new, {}).values()), list(cells.get(first, {}).values())
    if min(len(mine), len(others)) < RULES["job_min_pairs"]:
        return dict(out, one_fetch_connection="unclear", connections="unclear")
    # Connections are counted, so there is no noise: every round must agree.
    out["one_fetch_connection"] = "yes" if all(r["fetch_connections"] == 1 for r in mine) else "no"
    out["connections"] = "yes" if all(max(r[k] for r in mine) <= min(r[k] for r in others) for k in ("connections", "fetch_connections")) else "no"
    return out


def medians(runs):
    """The table of a job: the median of the valid rounds for each cell."""
    keys = ("mib_s", "target_share", "total_s_gib", "client_s_gib", "broker_s_gib", "total_without_jit_s_gib", "jit_share",
            "rss_bytes", "heap_peak_bytes", "buffered_mean_bytes", "buffered_max_bytes", "connections", "fetch_connections", "fetches_s",
            "decoder_threads", "connection_threads")
    return {cell: dict({k: statistics.median(r[k] for r in rounds.values()) for k in keys if all(r.get(k) is not None for r in rounds.values())},
                       rounds=len(rounds)) for cell, rounds in valid(runs).items()}


# ---- all jobs of one data set

def combine(summaries):
    """The jobs of one kind. The rounds of different jobs are never mixed: a conclusion needs three jobs that agree."""
    if len(set(s["job"] for s in summaries)) != len(summaries):
        raise ValueError("the same job is given twice")
    for key in ("kind", "data", "versions", "settings", "rules"):
        if any(s[key] != summaries[0][key] for s in summaries):
            raise ValueError("the jobs differ in " + key)
    if any(not s["cpus"]["good_for_conclusions"] for s in summaries):
        raise ValueError("a job ran on a machine that is too small")
    enough = len(summaries) >= RULES["jobs"]

    def agreed(says, values):
        if not enough:
            return "none, %d of %d jobs" % (len(says), RULES["jobs"])
        return says[0] if len(set(says)) == 1 and says[0] in values else "none, the jobs do not agree or are unclear"

    out = {"claims": {}, "differences": {}}
    for name in summaries[0]["claims"]:
        says = [s["claims"][name] for s in summaries]
        out["claims"][name] = {"jobs": says, "conclusion": agreed(says, ("yes", "no"))}
    for name, quantities in summaries[0]["compare"].items():
        for key in quantities:
            jobs = [s["compare"][name][key] for s in summaries]
            says = [j["outcome"] for j in jobs]
            out["differences"][name, key] = {"jobs": says, "job_ratios": [j["ratio"] for j in jobs],
                                             "conclusion": agreed(says, ("lower", "higher"))}
    return out


def main(paths):
    kinds = {}
    for path in paths:
        with open(path) as f:
            s = json.load(f)
        kinds.setdefault((s["data"], s["kind"]), []).append(s)
    for (data, kind), summaries in sorted(kinds.items()):
        result = combine(summaries)
        print("== %s, %s, %d jobs" % (data, kind, len(summaries)))
        for name, c in result["claims"].items():
            print("%s: %s (%s)\n    %s" % (name, c["conclusion"], ", ".join(c["jobs"]), CLAIMS[name]))
        for (name, key), d in result["differences"].items():
            print("%-32s %-24s %s: %s" % (name, key, d["conclusion"], ", ".join(
                "%s %s" % (o, "-" if r is None else "%+.1f%%" % (100 * (r - 1))) for o, r in zip(d["jobs"], d["job_ratios"]))))


if __name__ == "__main__":
    main(sys.argv[1:])
