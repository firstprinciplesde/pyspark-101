# Databricks notebook source
# MAGIC %md # Chapter 19: the nine mistakes, each run wrong then fixed (the full set lives in firstprinciplesde/pyspark-anti-patterns)
# COMMAND ----------
import time, pandas as pd
from pyspark.sql import functions as F, Window
RAW = "/Volumes/workspace/pyspark101/raw"
o = (spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')
       .withColumns({"amount": F.col("amount").try_cast("double"), "order_id": F.col("order_id").cast("int"), "customer_id": F.col("customer_id").cast("int"),
                     "d": F.coalesce(F.expr("try_to_date(order_date,'yyyy-MM-dd')"), F.expr("try_to_date(order_date,'dd/MM/yyyy')"))}))
def timeit(label, fn, n=3):
    ts = []
    for _ in range(n):
        t = time.perf_counter(); fn(); ts.append(time.perf_counter() - t)
    print(f"{label:38} median {sorted(ts)[n // 2]:.2f}s")

# COMMAND ----------
# MAGIC %md ## 1 Python UDF where a built-in exists
# COMMAND ----------
from pyspark.sql.functions import udf
up = udf(lambda s: s.upper() if s else None, "string")
timeit("python udf upper", lambda: o.select(F.sum(F.length(up("city")))).collect())
timeit("built-in upper", lambda: o.select(F.sum(F.length(F.upper("city")))).collect())

# COMMAND ----------
# MAGIC %md ## 3 withColumn in a loop vs one select
# COMMAND ----------
def loop():
    df = o
    for i in range(60): df = df.withColumn(f"c{i}", F.col("amount") + i)
    return df.agg(*[F.sum(f"c{i}") for i in range(60)]).collect()
def once():
    return o.select("*", *[(F.col("amount") + i).alias(f"c{i}") for i in range(60)]).agg(*[F.sum(f"c{i}") for i in range(60)]).collect()
timeit("withColumn x60", loop); timeit("one select", once)
t = time.perf_counter(); df = o
for i in range(300): df = df.withColumn(f"c{i}", F.col("amount") + i)
print("building 300 columns (no action):", round(time.perf_counter() - t, 2), "s")

# COMMAND ----------
# MAGIC %md ## 4 collect and toPandas on big data
# COMMAND ----------
timeit("aggregate in Spark then collect", lambda: o.groupBy("city").agg(F.sum("amount")).collect())
timeit("toPandas of 100k rows", lambda: o.toPandas(), 1)

# COMMAND ----------
# MAGIC %md ## 5 window without partitionBy (one task for everything) vs partitioned
# COMMAND ----------
timeit("row_number, no partitionBy", lambda: o.withColumn("rn", F.row_number().over(Window.orderBy("amount"))).where("rn = 1").collect())
timeit("row_number, partitionBy city", lambda: o.withColumn("rn", F.row_number().over(Window.partitionBy("city").orderBy("amount"))).where("rn = 1").collect())

# COMMAND ----------
# MAGIC %md ## 7 union by position silently mixes columns when the types match (with different types ANSI at least raises an error)
# COMMAND ----------
a = spark.createDataFrame([("1", "x")], "id STRING, tag STRING"); b = spark.createDataFrame([("y", "2")], "tag STRING, id STRING")   # same types, columns in a different order
try:
    a.union(b).show()
except Exception as e:
    print("union by position:", str(e)[:150])
a.unionByName(b).show()

# COMMAND ----------
# MAGIC %md ## 8 dropDuplicates for "latest": arbitrary vs window
# COMMAND ----------
x = spark.createDataFrame([(1, "2025-01-01", "old"), (1, "2025-03-01", "new")], "id INT, d STRING, v STRING")
x.dropDuplicates(["id"]).show()
x.withColumn("rn", F.row_number().over(Window.partitionBy("id").orderBy(F.desc("d")))).where("rn = 1").drop("rn").show()
