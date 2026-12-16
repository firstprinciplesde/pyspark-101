# Databricks notebook source
# MAGIC %md # Chapter 5: Writing data
# COMMAND ----------
from pyspark.sql import functions as F
RAW = "/Volumes/workspace/pyspark101/raw"; OUT = "/Volumes/workspace/pyspark101/raw/out"
orders = spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"').withColumn("amount", F.col("amount").try_cast("double"))

# COMMAND ----------
# MAGIC %md ## Save modes on a plain Parquet folder
# COMMAND ----------
p = f"{OUT}/modes"
orders.limit(10).write.mode("overwrite").parquet(p)
for mode in ("append", "ignore", "overwrite"):
    orders.limit(5).write.mode(mode).parquet(p)
    print(mode, spark.read.parquet(p).count())
try:
    orders.limit(5).write.parquet(p)             # default mode: errorifexists
except Exception as e:
    print("default:", type(e).__name__)

# COMMAND ----------
# MAGIC %md ## How many files? one per partition. Then partitionBy
# COMMAND ----------
def nfiles(path): return len([f for f in dbutils.fs.ls(path) if f.name.endswith(".parquet") or f.name.endswith(".csv")])
orders.repartition(8).write.mode("overwrite").parquet(f"{OUT}/eight"); print("repartition(8):", nfiles(f"{OUT}/eight"))
orders.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/one");   print("coalesce(1):", nfiles(f"{OUT}/one"))
orders.write.mode("overwrite").partitionBy("city").parquet(f"{OUT}/by_city"); display(dbutils.fs.ls(f"{OUT}/by_city"))

# COMMAND ----------
# MAGIC %md ## maxRecordsPerFile and compression (test: the docs page for DataFrameWriter could not be read)
# COMMAND ----------
orders.repartition(1).write.mode("overwrite").option("maxRecordsPerFile", 25000).parquet(f"{OUT}/capped"); print("capped:", nfiles(f"{OUT}/capped"))
for codec in ("snappy", "gzip", "zstd", "none"):
    pth = f"{OUT}/c_{codec}"; orders.write.mode("overwrite").option("compression", codec).parquet(pth)
    print(codec, sum(f.size for f in dbutils.fs.ls(pth) if f.name.endswith(".parquet")) // 1024, "KB")

# COMMAND ----------
# MAGIC %md ## Tables: saveAsTable (managed) vs save to a path; selective overwrite is in chapter 15
# COMMAND ----------
orders.write.mode("overwrite").saveAsTable("workspace.pyspark101.orders_raw")
spark.sql("DESCRIBE EXTENDED workspace.pyspark101.orders_raw").filter("col_name in ('Type','Provider','Location')").show(truncate=False)
