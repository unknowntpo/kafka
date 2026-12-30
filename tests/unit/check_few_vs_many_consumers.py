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

import copy

import pytest

from kafkatest.tests.few_vs_many_consumers import analysis

# 16 physical cores with two CPUs each and two caches: CPU n and CPU n + 16 are one core.
BIG = [[[c, c + 16] for c in range(0, 8)], [[c, c + 16] for c in range(8, 16)]]
CELL = {"w0": 1000, "consumers": [[0], [1]], "broker_cpus": [2, 3], "partitions": 4, "rate": 100.0, "classes": "/v/classes/"}


def role(cpu, busy, stolen=0.0, disk=0, jit=0.0):
    """30 seconds in which a process used cpu seconds, and all programs on its CPUs busy seconds."""
    def at(t, share):
        return {"time": t, "cpus": [busy * share, 0.0, stolen * share], "processes": {"7": {
            "cpu": cpu * share, "disk_read": disk * share,
            "threads": {"7": ["app", (cpu - jit) * share], "8": ["C2 CompilerThre", jit * share]}}}}
    return {"start": at(1000.5, 0), "end": at(1030.5, 1)}


def client(cpu=12.0, mib_s=50, **kwargs):
    lines = ["CODE /v/classes/ 1"] + ["T %d 0 %d 2 900000 %d" % (s * 1000, (s - 990) * mib_s * 2 ** 20, s) for s in range(990, 1033)] + ["DONE 0 1 0"]
    return dict(role(cpu, kwargs.pop("busy", cpu), **kwargs), exit_codes=[0, 0], errors=["", ""], output=[lines, lines], rss={"7": 5}, connections=4)


def runs(costs):
    """costs: {cell: [cost of each round, None for a void one]}"""
    return [{"cell": cell, "round": r, "result": {"void": [] if x else ["steal"], "errors": [], "target_share": 1.0, "total_s_gib": x,
                                                  "total_without_jit_s_gib": x}}
            for cell, values in costs.items() for r, x in enumerate(values, 1)]


def job(name, ratio, noise=0.01):
    compared = analysis.compare(runs({"a": [1.0] * 5, "again": [1 + noise] * 5, "b": [ratio] * 5}), [("b", "a")], "a", "again")
    return {"job": name, "kind": "compare", "data": "lz4", "versions": 1, "settings": 1, "cpus": {"good_for_conclusions": True}, "compare": compared}


class CheckFewVsManyConsumers(object):

    def check_roles_have_whole_cores(self):
        plan = analysis.cpu_plan(BIG)
        assert plan["rest"] == [0, 1, 16, 17]
        assert plan["broker"] == [2, 3, 4, 5, 18, 19, 20, 21]
        assert plan["clients"] == [14, 15, 30, 31]
        assert plan["clients_have_own_cache"] and plan["good_for_conclusions"]
        assert len(plan["rest"] + plan["broker"] + plan["clients"] + plan["idle"]) == 32

    def check_small_machine_is_only_for_trials(self):
        plan = analysis.cpu_plan([[[0], [1], [2], [3]]])
        assert (plan["rest"], plan["broker"], plan["clients"]) == ([0], [1], [2, 3])
        assert not plan["good_for_conclusions"] and not plan["clients_have_own_cache"]

    def check_cost_of_a_run(self):
        r = analysis.evaluate(client(), role(6.0, 6.0), CELL)
        assert r["errors"] == r["void"] == r["flags"] == []
        assert r["mib_s"] == pytest.approx(100)
        assert r["client_s_gib"] == pytest.approx(12 / 30.0 / (100 / 1024.0))
        assert r["total_s_gib"] == pytest.approx(18 / 30.0 / (100 / 1024.0))
        assert r["target_share"] == pytest.approx(1)

    @pytest.mark.parametrize("measured, reason", [
        ((client(stolen=0.7), role(6.0, 6.0)), "steal on the CPUs of the clients"),
        ((client(), role(6.0, 6.0, stolen=0.7)), "steal on the CPUs of the broker"),
        ((client(busy=14.0), role(6.0, 6.0)), "other programs on the CPUs of the clients"),
        ((client(), role(6.0, 8.0)), "other programs on the CPUs of the broker"),
        ((client(), role(6.0, 6.0, disk=2 ** 26)), "disk reads"),
        ((client(jit=1.3), role(6.0, 6.0)), "jit"),
        ((client(), role(6.0, 6.0)), "group not settled")])
    def check_void_runs(self, measured, reason):
        cell = dict(CELL, w0=905) if reason == "group not settled" else CELL
        r = analysis.evaluate(measured[0], measured[1], cell)
        assert (r["void"], r["errors"]) == ([reason], [])

    def check_wrong_results_are_errors(self):
        good = client()
        for change in (lambda c: c.update(exit_codes=[0, 3]),
                       lambda c: c["output"].__setitem__(0, [x.replace("DONE 0 1 0", "DONE 0 1 1") for x in c["output"][0]]),
                       lambda c: c["output"].__setitem__(0, [x.replace("/v/", "/w/") for x in c["output"][0]])):
            bad = copy.deepcopy(good)
            change(bad)
            assert analysis.evaluate(bad, role(6.0, 6.0), CELL)["errors"]

    def check_control(self):
        quiet = [1.0, 1.01, 0.99, 1.0, 1.02, 0.98, 1.0, 1.01, 1.0, 0.99]

        def reasons(costs):
            return analysis.control(runs({"a": [1.0] * 10, "b": costs}), "a", "b")["reasons"]

        assert reasons(quiet) == []
        assert reasons([x + 0.05 for x in quiet]) == ["two equal cells differ"]
        assert reasons([0.9, 1.1] * 5) == ["the differences spread too much"]
        assert reasons(quiet[:7] + [None] * 3) == ["only 7 valid pairs"]
        assert reasons([None] * 10) == ["only 0 valid pairs", "too many void runs", "the target rate was not held"]

    def check_job_outcome(self):
        name = "b / a"
        assert job("1", 0.95)["compare"]["comparisons"][name]["outcome"] == "lower"
        assert job("1", 1.05)["compare"]["comparisons"][name]["outcome"] == "higher"
        assert job("1", 0.95, noise=0.06)["compare"]["comparisons"][name]["outcome"] == "unclear"

    def check_jobs_must_agree(self):
        same = analysis.combine([job("1", 0.80), job("2", 0.85), job("3", 0.95)])["b / a"]
        assert (same["conclusion"], same["worth_it"], same["ratio"]) == ("lower", True, 0.85)
        assert not analysis.combine([job("1", 0.93), job("2", 0.85), job("3", 0.95)])["b / a"]["worth_it"]
        for third in (job("3", 1.05), job("3", 0.8, noise=0.3)):
            assert analysis.combine([job("1", 0.80), job("2", 0.85), third])["b / a"]["conclusion"] == "none, the jobs do not agree"
        assert analysis.combine([job("1", 0.80), job("2", 0.85)])["b / a"]["conclusion"] == "none, 2 of 3 jobs"
        with pytest.raises(ValueError):
            analysis.combine([job("1", 0.80), job("1", 0.80), job("2", 0.80)])
