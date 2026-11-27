"""python -m sparkcost [scale]   runs the workloads with event logging, then reports on the log"""
import sys
from pathlib import Path

import pandas as pd

from sparkcost.eventlog import read_jobs, read_tasks
from sparkcost.report import costs, findings, scorecard
from sparkcost.workloads import WORKLOADS, run_all

pd.set_option("display.width", 250)
pd.set_option("display.max_colwidth", 70)


def main() -> None:
    scale = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    log = run_all(Path("eventlogs"), scale)
    tasks, jobs = read_tasks(log), read_jobs(log)
    cost = costs(tasks, jobs)
    print(f"event log: {log}  ({len(tasks)} tasks)\n")
    print("== cost by team and workload")
    print(cost.drop(columns=["busy_usd"]).to_string(index=False))
    print("\n== by team")
    print(cost.groupby("team")[["core_seconds", "billed_usd"]].sum().round(5).to_string())
    f = findings(tasks, cost)
    print("\n== findings")
    print(f.to_string(index=False))
    print("\n== planted vs flagged")
    print(scorecard(f, WORKLOADS).to_string(index=False))


if __name__ == "__main__":
    main()
