# Databricks notebook source
# MAGIC %md # Chapters 11 and 12 on serverless: lazy evaluation, and what cache does here (the job counts come from the local run)
# COMMAND ----------
from pyspark.sql import functions as F
import time
RAW = "/Volumes/workspace/pyspark101/raw"
o = spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"').withColumn("amount", F.col("amount").try_cast("double"))

# COMMAND ----------
# MAGIC %md ## Lazy: nothing is read until an action. A typo in a path only fails at the action
# COMMAND ----------
t = time.perf_counter(); big = o.where("amount > 100").select("order_id", "amount"); print("transformations:", round(time.perf_counter() - t, 3), "s")
t = time.perf_counter(); print(big.count(), "rows,", round(time.perf_counter() - t, 2), "s")
try:
    spark.read.csv(f"{RAW}/does_not_exist.csv", header=True).count()
except Exception as e:
    print("wrong path fails at read time:", str(e)[:100])

# COMMAND ----------
# MAGIC %md ## Four scattered actions on the same lineage
# COMMAND ----------
def run(df, label):
    ts = []
    for act in (lambda: df.count(), lambda: df.show(3), lambda: df.groupBy("status").count().collect(), lambda: df.agg(F.sum("amount")).first()):
        t = time.perf_counter(); act(); ts.append(round(time.perf_counter() - t, 2))
    print(label, ts, "total", round(sum(ts), 2))
run(o, "no cache   ")

# COMMAND ----------
# MAGIC %md ## cache() on serverless (Free Edition): test, do not assume
# COMMAND ----------
try:
    c = o.cache(); c.count(); run(c, "cache()    ")
except Exception as e:
    print("cache on serverless:", type(e).__name__, str(e)[:300])
# COMMAND ----------
# MAGIC %md ## The portable fix: write the cleaned result once, read it back
# COMMAND ----------
o.write.mode("overwrite").parquet(f"{RAW}/out/clean_orders"); clean = spark.read.parquet(f"{RAW}/out/clean_orders"); run(clean, "parquet    ")
spark.sql("CREATE OR REPLACE TEMP VIEW v AS SELECT * FROM parquet.`%s/out/clean_orders`" % RAW)
