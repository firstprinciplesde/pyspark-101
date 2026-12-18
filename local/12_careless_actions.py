"""Chapter 12: the careless-actions story. Four scattered actions each re-read the CSV.
Counts jobs and file scans from the SQL tab metrics, then fixes it three ways: one pass, cache, write once."""
import os
from common import get_spark, jobs_run, DATA
from pyspark.sql import functions as F

spark = get_spark("ch12-careless")
path = os.path.join(DATA, "orders.csv")


def build():
    df = spark.read.csv(path, header=True)
    return (df.withColumn("amount", F.col("amount").try_cast("double"))
              .withColumn("status", F.lower(F.trim("status")))
              .where(F.col("amount").isNotNull()))


def careless():
    df = build()
    df.count()                                   # action 1: read + parse the whole file
    df.show(3)                                   # action 2: read again
    df.groupBy("status").count().show()          # action 3: read again
    return df.select(F.sum("amount")).first()    # action 4: read again


def one_pass():
    df = build()
    return df.agg(F.count("*").alias("n"), F.sum("amount").alias("total")).first()


def cached():
    df = build().cache()
    df.count()                                   # fills the cache (one read)
    df.show(3)                                   # from cache
    df.groupBy("status").count().show()          # from cache
    out = df.select(F.sum("amount")).first()     # from cache
    df.unpersist()
    return out

careless(); one_pass(); cached()   # warm-up: the first run of anything is slow, so it is not timed
for name, fn in [("careless (4 actions)", careless), ("one aggregate", one_pass), ("cache then 4 actions", cached)]:
    _, n, dt = jobs_run(spark, fn)
    print(f"{name:25} jobs={n:3}  seconds={dt:6.2f}")
print("Spark UI: http://localhost:4040/SQL/  look at the number of files read per query. Enter to stop.")
input() if __import__("sys").stdin.isatty() else None
