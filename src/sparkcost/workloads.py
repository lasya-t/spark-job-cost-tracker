"""Spark jobs with known problems planted in them, each run under its own job group so the event log
can attribute every task back to the workload (and team) that caused it."""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from sparkcost.eventlog import latest_log

# workload -> (team, planted problem or None)
WORKLOADS = {
    "daily_usage_agg": ("billing", None),
    "skewed_join": ("fraud", "skew"),
    "skewed_join_with_aqe": ("fraud", None),
    "join_without_broadcast": ("marketing", "shuffle"),
    "join_with_broadcast": ("marketing", None),
    "reused_without_cache": ("network", "rescan"),
    "reused_with_cache": ("network", None),
    "wide_sort_few_partitions": ("billing", "spill"),
}


def session(log_dir: Path, app: str = "cost-tracker") -> SparkSession:
    log_dir.mkdir(parents=True, exist_ok=True)
    s = (SparkSession.builder.master("local[2]").appName(app)
         .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
         .config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", str(log_dir.resolve()))
         .config("spark.eventLog.compress", "false")  # Spark 4 defaults to zstd, which plain Python cannot read
         .config("spark.eventLog.rolling.enabled", "false")
         .config("spark.driver.memory", "1g")
         .config("spark.sql.shuffle.partitions", "16")
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")  # each workload decides for itself
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


def write_inputs(spark: SparkSession, root: Path, scale: int = 1) -> dict[str, str]:
    n = 2_000_000 * scale
    usage = (spark.range(n).select(
        (F.col("id") % 200_000).alias("subscriber_id"),
        (F.rand(1) * 500).alias("mb"),
        # 40% of events come from one test SIM that a load generator hammers
        F.when(F.rand(2) < 0.4, F.lit(7)).otherwise(F.col("id") % 200_000).alias("skewed_subscriber_id")))
    subs = spark.range(200_000).select(F.col("id").alias("subscriber_id"),
                                       (F.col("id") % 50).alias("plan_id"), (F.rand(3) * 100).alias("credit_score"))
    plans = spark.range(50).select(F.col("id").alias("plan_id"), (F.col("id") * 5 + 20).alias("price"))
    paths = {k: str(root / k) for k in ("usage", "subscribers", "plans")}
    for df, k in ((usage, "usage"), (subs, "subscribers"), (plans, "plans")):
        df.write.mode("overwrite").parquet(paths[k])
    return paths


def run(spark: SparkSession, name: str, paths: dict[str, str]) -> None:
    team, _ = WORKLOADS[name]
    sc = spark.sparkContext
    sc.setJobGroup(name, f"team={team}")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    usage, subs, plans = (spark.read.parquet(paths[k]) for k in ("usage", "subscribers", "plans"))
    if name == "daily_usage_agg":
        usage.groupBy("subscriber_id").agg(F.sum("mb")).write.mode("overwrite").format("noop").save()
    elif name in ("skewed_join", "skewed_join_with_aqe"):
        if name.endswith("aqe"):
            spark.conf.set("spark.sql.adaptive.enabled", "true")
            spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
        u = usage.withColumnRenamed("subscriber_id", "real_id").withColumnRenamed("skewed_subscriber_id", "subscriber_id")
        u.join(subs, "subscriber_id").groupBy("plan_id").agg(F.sum("mb")).write.mode("overwrite").format("noop").save()
    elif name in ("join_without_broadcast", "join_with_broadcast"):
        # subscribers with their plan price is a 200k-row dimension: small enough to send to every task
        dim = subs.join(F.broadcast(plans), "plan_id").select("subscriber_id", "price")
        if name.endswith("with_broadcast"):
            dim = F.broadcast(dim)
        usage.join(dim, "subscriber_id").agg(F.sum(F.col("mb") * F.col("price"))).collect()
    elif name in ("reused_without_cache", "reused_with_cache"):
        heavy = usage.filter("mb > 100").withColumn("gb", F.col("mb") / 1024)
        if name.endswith("with_cache"):
            heavy = heavy.cache()
        for col in ("subscriber_id", "skewed_subscriber_id"):
            heavy.groupBy(col).agg(F.sum("gb")).write.mode("overwrite").format("noop").save()
        heavy.agg(F.max("gb")).collect()
        heavy.unpersist()
    elif name == "wide_sort_few_partitions":
        wide = usage.select("*", *[(F.col("mb") * i).alias(f"c{i}") for i in range(12)])
        wide.repartition(2).sortWithinPartitions("mb").write.mode("overwrite").format("noop").save()
    sc.setJobGroup("", "")


def run_all(log_dir: Path, scale: int, only: list[str] | None = None) -> Path:
    data = Path(tempfile.mkdtemp(prefix="sparkcost_"))
    spark = session(log_dir)
    try:
        paths = write_inputs(spark, data, scale)
        for name in only or WORKLOADS:
            run(spark, name, paths)
    finally:
        spark.stop()
        shutil.rmtree(data, ignore_errors=True)
    return latest_log(log_dir)
