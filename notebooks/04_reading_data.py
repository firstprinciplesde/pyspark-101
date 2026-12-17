# Databricks notebook source
# MAGIC %md # Chapter 4: Reading data
# COMMAND ----------
from pyspark.sql import functions as F
RAW = "/Volumes/workspace/pyspark101/raw"

# COMMAND ----------
# MAGIC %md ## CSV: the defaults hurt. Line breaks inside quotes need multiLine
# COMMAND ----------
default = spark.read.csv(f"{RAW}/orders.csv", header=True)
print("default rows:", default.count())
fixed = spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')
print("multiLine rows:", fixed.count())     # a line break inside a quoted note splits one record into two when multiLine is off

# COMMAND ----------
# MAGIC %md ## Modes and the corrupt-record column
# COMMAND ----------
ddl = "order_id INT, customer_id INT, order_date STRING, amount DOUBLE, status STRING, city STRING, note STRING, _corrupt STRING"
for mode in ("PERMISSIVE", "DROPMALFORMED"):
    d = spark.read.csv(f"{RAW}/orders.csv", header=True, schema=ddl, mode=mode, multiLine=True, escape='"',
                       columnNameOfCorruptRecord="_corrupt")
    print(mode, "count():", d.count(), "| rows after collect():", len(d.collect()), "| rows with a parsed amount:", d.agg(F.count("amount")).first()[0], "| corrupt rows:", d.where("_corrupt is not null").count() if mode == "PERMISSIVE" else "n/a")
try:
    spark.read.csv(f"{RAW}/orders.csv", header=True, schema=ddl.replace(", _corrupt STRING", ""), mode="FAILFAST", multiLine=True, escape='"').agg(F.count("amount")).first()
except Exception as e:
    print("FAILFAST:", str(e)[:160])

# COMMAND ----------
# MAGIC %md ## JSON: JSON Lines by default, multiLine for an array file, nested fields
# COMMAND ----------
ev = spark.read.json(f"{RAW}/events.json"); ev.printSchema()
multi = spark.read.json(f"{RAW}/events_multi.json", multiLine=True); print("multi rows:", multi.count())
ev.select("event_id", "user.id", "device.os", F.size("items").alias("n_items"), "properties.campaign").show(5)

# COMMAND ----------
# MAGIC %md ## Parquet, text, binaryFile, source file name
# COMMAND ----------
spark.read.parquet(f"{RAW}/customers.parquet").printSchema()
spark.read.text(f"{RAW}/app.log").show(3, truncate=False)
spark.read.format("binaryFile").load(f"{RAW}/*.parquet").select("path", "length").show(truncate=False)
spark.read.csv(f"{RAW}/orders.csv", header=True).select("order_id", "_metadata.file_name", "_metadata.file_size").show(3)

# COMMAND ----------
# MAGIC %md ## inferSchema costs a pass over the data
# COMMAND ----------
import time
for opts in ({"inferSchema": "false"}, {"inferSchema": "true"}):
    t = time.perf_counter(); sc = spark.read.csv(f"{RAW}/orders.csv", header=True, **opts).schema; print(opts, round(time.perf_counter() - t, 2), "s to get the schema,", len(sc.fields), "columns")
