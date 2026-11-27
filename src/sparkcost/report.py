"""Cost per workload and team, plus rules that point at the reason a job is expensive."""
from __future__ import annotations

import pandas as pd

CORE_HOUR_USD = 0.10   # illustrative price of one executor core for an hour
SKEW_RATIO = 4.0       # slowest task vs median task in a stage
MIN_TASKS = 8
MB = 1024 ** 2
SHUFFLE_MB_PER_M_ROWS = 6  # more than this shuffled per million input rows suggests a join that should broadcast


def wall_seconds(jobs: pd.DataFrame) -> pd.Series:
    """Wall-clock time per workload, merging jobs that overlap (AQE submits some in parallel)."""
    out = {}
    for w, g in jobs.sort_values("start_ms").groupby("workload"):
        total, cur_s, cur_e = 0, None, None
        for r in g.itertuples():
            if cur_e is None or r.start_ms > cur_e:
                total += 0 if cur_e is None else cur_e - cur_s
                cur_s, cur_e = r.start_ms, r.end_ms
            else:
                cur_e = max(cur_e, r.end_ms)
        out[w] = (total + (cur_e - cur_s)) / 1000
    return pd.Series(out, name="wall_seconds")


def costs(tasks: pd.DataFrame, jobs: pd.DataFrame | None = None, cores: int = 2) -> pd.DataFrame:
    g = tasks.groupby(["team", "workload"])
    out = g.agg(tasks=("task_id", "size"), core_seconds=("run_ms", lambda s: s.sum() / 1000),
                cpu_share=("cpu_ms", "sum"), gc_share=("gc_ms", "sum"),
                input_rows_m=("input_rows", lambda s: s.sum() / 1e6),
                shuffle_mb=("shuffle_write_bytes", lambda s: s.sum() / MB),
                spill_mb=("disk_spilled", lambda s: s.sum() / MB))
    run_ms = g.run_ms.sum()
    out["cpu_share"] = (out.cpu_share / run_ms).round(2)
    out["gc_share"] = (out.gc_share / run_ms).round(3)
    out = out.reset_index()
    if jobs is not None:
        # a cluster bills for every reserved core while the job runs, busy or not
        out["wall_seconds"] = out.workload.map(wall_seconds(jobs))
        out["utilisation"] = (out.core_seconds / (out.wall_seconds * cores)).round(2)
        out["billed_usd"] = out.wall_seconds * cores / 3600 * CORE_HOUR_USD
    out["busy_usd"] = out.core_seconds / 3600 * CORE_HOUR_USD
    return out.round({"core_seconds": 1, "wall_seconds": 1, "input_rows_m": 2, "shuffle_mb": 1, "spill_mb": 1,
                      "billed_usd": 5, "busy_usd": 5})


def stage_skew(tasks: pd.DataFrame) -> pd.DataFrame:
    g = tasks.groupby(["workload", "stage_id"]).run_ms
    s = pd.DataFrame({"tasks": g.size(), "max_ms": g.max(), "median_ms": g.median()})
    s["ratio"] = (s.max_ms / s.median_ms.clip(lower=1)).round(1)
    return s.reset_index()


def findings(tasks: pd.DataFrame, cost: pd.DataFrame) -> pd.DataFrame:
    """Rules over the log. Each returns (workload, problem, evidence)."""
    rows = []
    skew = stage_skew(tasks)
    for r in skew[(skew.tasks >= MIN_TASKS) & (skew.ratio >= SKEW_RATIO) & (skew.max_ms >= 300)].itertuples():
        rows.append((r.workload, "skew", f"stage {r.stage_id}: slowest task {r.max_ms} ms vs median {r.median_ms:.0f} ms"))
    for r in cost[cost.spill_mb > 0].itertuples():
        rows.append((r.workload, "spill", f"{r.spill_mb:.0f} MB spilled to disk"))
    for r in cost[cost.shuffle_mb / cost.input_rows_m.clip(lower=0.01) > SHUFFLE_MB_PER_M_ROWS].itertuples():
        rows.append((r.workload, "shuffle", f"shuffled {r.shuffle_mb:.0f} MB for {r.input_rows_m:.1f}M rows read"))
    # the same input read several times: several stages each read about as many rows as the biggest one
    per_stage = tasks.groupby(["workload", "stage_id"]).input_rows.sum().reset_index()
    for w, grp in per_stage[per_stage.input_rows > 0].groupby("workload"):
        big = grp.input_rows.max()
        n = int((grp.input_rows > 0.8 * big).sum())
        if n >= 3 and big >= 1e6:
            rows.append((w, "rescan", f"{n} stages each read ~{big / 1e6:.1f}M rows"))
    return pd.DataFrame(rows, columns=["workload", "problem", "evidence"]).sort_values(["workload", "problem"])


def scorecard(found: pd.DataFrame, planted: dict) -> pd.DataFrame:
    """Planted problem per workload against what the rules flagged."""
    rows = []
    for w, (team, problem) in planted.items():
        flags = sorted(found.loc[found.workload == w, "problem"])
        rows.append({"workload": w, "team": team, "planted": problem or "-", "flagged": ",".join(flags) or "-",
                     "caught": "-" if problem is None else ("yes" if problem in flags else "NO"),
                     "extra_flags": ",".join(f for f in flags if f != problem) or "-"})
    return pd.DataFrame(rows)
