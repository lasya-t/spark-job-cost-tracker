import json

import pandas as pd

from sparkcost.eventlog import read_jobs, read_tasks
from sparkcost.report import costs, findings, scorecard, wall_seconds


def _task(stage, tid, run_ms, rows=0, shuffle=0, spill=0):
    return {"Event": "SparkListenerTaskEnd", "Stage ID": stage,
            "Task Info": {"Task ID": tid, "Failed": False},
            "Task Metrics": {"Executor Run Time": run_ms, "Executor CPU Time": run_ms * 5e5, "JVM GC Time": 1,
                             "Memory Bytes Spilled": spill, "Disk Bytes Spilled": spill,
                             "Input Metrics": {"Records Read": rows},
                             "Shuffle Read Metrics": {"Remote Bytes Read": 0, "Local Bytes Read": 0},
                             "Shuffle Write Metrics": {"Shuffle Bytes Written": shuffle}}}


def _log(tmp_path):
    ev = [
        {"Event": "SparkListenerJobStart", "Job ID": 0, "Submission Time": 0, "Stage IDs": [0],
         "Properties": {"spark.jobGroup.id": "etl", "spark.job.description": "team=billing"}},
        *[_task(0, i, 100 if i else 2000, rows=10, shuffle=10) for i in range(10)],
        {"Event": "SparkListenerJobEnd", "Job ID": 0, "Completion Time": 3000},
        {"Event": "SparkListenerJobStart", "Job ID": 1, "Submission Time": 3000, "Stage IDs": [1],
         "Properties": {}},
        _task(1, 99, 50, spill=5 * 1024 ** 2),
        {"Event": "SparkListenerJobEnd", "Job ID": 1, "Completion Time": 3100},
    ]
    p = tmp_path / "app-1"
    p.write_text("\n".join(json.dumps(e) for e in ev))
    return p


def test_tasks_are_tagged_with_group_and_team(tmp_path):
    t = read_tasks(_log(tmp_path))
    assert len(t) == 11
    assert set(t[t.stage_id == 0].team) == {"billing"}
    assert set(t[t.stage_id == 1].workload) == {"untagged"}


def test_costs_and_rules(tmp_path):
    log = _log(tmp_path)
    tasks, jobs = read_tasks(log), read_jobs(log)
    c = costs(tasks, jobs).set_index("workload")
    assert c.loc["etl", "core_seconds"] == 2.9
    assert c.loc["etl", "wall_seconds"] == 3.0
    f = findings(tasks, c.reset_index())
    assert {("etl", "skew"), ("untagged", "spill")} <= set(zip(f.workload, f.problem))


def test_overlapping_jobs_are_not_double_counted():
    jobs = pd.DataFrame({"workload": ["w"] * 3, "start_ms": [0, 500, 2000], "end_ms": [1000, 1500, 2500]})
    assert wall_seconds(jobs)["w"] == 2.0


def test_scorecard_marks_missed_problems():
    found = pd.DataFrame({"workload": ["a"], "problem": ["shuffle"], "evidence": [""]})
    s = scorecard(found, {"a": ("t", "skew"), "b": ("t", None)}).set_index("workload")
    assert s.loc["a", "caught"] == "NO" and s.loc["a", "extra_flags"] == "shuffle"
    assert s.loc["b", "caught"] == "-"
