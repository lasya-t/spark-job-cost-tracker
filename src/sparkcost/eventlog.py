"""Read a Spark event log (JSON lines) into one row per task, tagged with its job group and team."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd


def read_tasks(path: Path) -> pd.DataFrame:
    stage_group: dict[int, tuple[str, str]] = {}
    stage_name: dict[int, str] = {}
    tasks = []
    with open(path) as fh:
        for line in fh:
            e = json.loads(line)
            ev = e["Event"]
            if ev == "SparkListenerJobStart":
                props = e.get("Properties", {})
                group = props.get("spark.jobGroup.id") or "untagged"
                desc = props.get("spark.job.description") or ""
                team = desc.split("team=", 1)[1] if "team=" in desc else "unknown"
                for s in e["Stage IDs"]:
                    stage_group.setdefault(s, (group, team))
            elif ev == "SparkListenerStageCompleted":
                stage_name[e["Stage Info"]["Stage ID"]] = e["Stage Info"]["Stage Name"]
            elif ev == "SparkListenerTaskEnd":
                m, info = e.get("Task Metrics") or {}, e["Task Info"]
                if not m:
                    continue
                sr, sw = m.get("Shuffle Read Metrics", {}), m.get("Shuffle Write Metrics", {})
                tasks.append({
                    "stage_id": e["Stage ID"], "task_id": info["Task ID"], "failed": info["Failed"],
                    "run_ms": m["Executor Run Time"], "cpu_ms": m["Executor CPU Time"] / 1e6,
                    "gc_ms": m["JVM GC Time"],
                    # Bytes Read stays near zero for Parquet scans on a local filesystem, so count records
                    "input_rows": m.get("Input Metrics", {}).get("Records Read", 0),
                    "shuffle_read_bytes": sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0),
                    "shuffle_write_bytes": sw.get("Shuffle Bytes Written", 0),
                    "memory_spilled": m["Memory Bytes Spilled"], "disk_spilled": m["Disk Bytes Spilled"],
                })
    df = pd.DataFrame(tasks)
    df["workload"] = df.stage_id.map(lambda s: stage_group.get(s, ("untagged", "unknown"))[0])
    df["team"] = df.stage_id.map(lambda s: stage_group.get(s, ("untagged", "unknown"))[1])
    df["stage_name"] = df.stage_id.map(stage_name)
    return df


def read_jobs(path: Path) -> pd.DataFrame:
    """One row per job with its wall-clock span, for working out how much of the reserved cluster sat idle."""
    start, rows = {}, []
    with open(path) as fh:
        for line in fh:
            e = json.loads(line)
            if e["Event"] == "SparkListenerJobStart":
                group = (e.get("Properties") or {}).get("spark.jobGroup.id") or "untagged"
                start[e["Job ID"]] = (e["Submission Time"], group)
            elif e["Event"] == "SparkListenerJobEnd" and e["Job ID"] in start:
                t0, group = start.pop(e["Job ID"])
                rows.append({"job_id": e["Job ID"], "workload": group, "start_ms": t0, "end_ms": e["Completion Time"]})
    return pd.DataFrame(rows)


def latest_log(log_dir: Path) -> Path:
    logs = [p for p in log_dir.iterdir() if p.is_file() and not p.name.startswith(".")]
    return max(logs, key=lambda p: p.stat().st_mtime)
