"""Chapter 13: plans, shuffle partitions, AQE, broadcast, skew and salting, on local data.
Everything prints a plan or a number you can find again in the Spark UI (http://localhost:4040)."""
import os
from common import get_spark, jobs_run, DATA
from pyspark.sql import functions as F

spark = get_spark("ch13-plans")
orders = spark.read.csv(os.path.join(DATA, "orders.csv"), header=True).withColumn("amount", F.col("amount").try_cast("double"))
cust = spark.read.parquet(os.path.join(DATA, "customers.parquet")).dropDuplicates(["customer_id"])

print("== 1. explain: filter and project are pushed to the scan, groupBy adds an Exchange (the shuffle)")
agg = orders.where("amount > 100").groupBy("city").agg(F.sum("amount").alias("total"))
agg.explain("formatted")

print("== 2. shuffle partitions: default 200 vs 8, AQE off, same query")
spark.read.csv(os.path.join(DATA, "orders.csv"), header=True).groupBy("city").count().collect()   # warm-up, not timed
for p in (200, 8):
    s = get_spark(f"p{p}", shuffle_partitions=p, aqe=False)
    s.conf.set("spark.sql.shuffle.partitions", str(p)); s.conf.set("spark.sql.adaptive.enabled", "false")
    df = s.read.csv(os.path.join(DATA, "orders.csv"), header=True).groupBy("city").count()
    _, n, dt = jobs_run(s, lambda: df.collect())
    print(f"shuffle.partitions={p:3} output partitions={df.rdd.getNumPartitions() if p==8 else 'see UI'} jobs={n} seconds={dt:.2f}")

print("== 3. join: sort-merge vs broadcast (threshold 10 MB default, hint overrides)")
j = orders.join(cust, "customer_id")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
j.explain()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
orders.join(F.broadcast(cust), "customer_id").explain()

spark.conf.set("spark.sql.shuffle.partitions", "200")   # section 2 changed it; skew uses the default
print("== 4. skew: one key holds about 60% of rows. Task times in the Stages tab show one long task")
sk = spark.read.csv(os.path.join(DATA, "skewed_orders.csv"), header=True)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
sk.join(cust, "customer_id").groupBy("segment").count().collect()   # warm-up, not timed
_, n, dt = jobs_run(spark, lambda: sk.join(cust, "customer_id").groupBy("segment").count().collect())
print(f"skewed join, AQE off: {dt:.2f}s")
spark.conf.set("spark.sql.adaptive.enabled", "true")
_, n, dt = jobs_run(spark, lambda: sk.join(cust, "customer_id").groupBy("segment").count().collect())
print(f"skewed join, AQE on : {dt:.2f}s")

print("== 5. salting by hand (shown for the interview answer; AQE already splits skew in most cases)")
SALT = 8
salted = sk.withColumn("salt", (F.rand(seed=1) * SALT).cast("int"))
cust_s = cust.crossJoin(spark.range(SALT).withColumnRenamed("id", "salt").withColumn("salt", F.col("salt").cast("int")))
r = salted.join(cust_s, ["customer_id", "salt"]).groupBy("segment").count().collect()
print(sorted((x["segment"], x["count"]) for x in r))
print("Open the Spark UI: Jobs, Stages (task time distribution), SQL (plans), Executors. Enter to stop.")
input() if __import__("sys").stdin.isatty() else None
