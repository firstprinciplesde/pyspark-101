"""Shared helpers for the local runs (chapters 11, 12, 13). Spark UI opens at http://localhost:4040."""
import os, time
from pyspark.sql import SparkSession

DATA = os.environ.get("PYSPARK101_DATA", os.path.join(os.path.dirname(__file__), "..", "out"))


def get_spark(app="pyspark-101", shuffle_partitions=None, aqe=True):
    b = (SparkSession.builder.master("local[4]").appName(app)
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.adaptive.enabled", str(aqe).lower()))
    if shuffle_partitions is not None:
        b = b.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def jobs_run(spark, fn):
    """Run fn() and return (result, number of Spark jobs it started, seconds).
    Uses the status tracker: counts job ids that appeared while fn ran."""
    sc = spark.sparkContext
    tracker = sc.statusTracker()
    before = set(tracker.getJobIdsForGroup())
    group = f"g{time.time_ns()}"
    sc.setJobGroup(group, "jobs_run")
    t0 = time.perf_counter()
    res = fn()
    dt = time.perf_counter() - t0
    n = len(set(tracker.getJobIdsForGroup(group)))
    sc.setJobGroup("", "")
    return res, n, dt
