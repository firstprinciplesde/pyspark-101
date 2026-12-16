# Databricks notebook source
# MAGIC %md # Chapter 16: Structured Streaming basics (serverless: availableNow trigger, files as the source)
# COMMAND ----------
from pyspark.sql import functions as F
BASE = "/Volumes/workspace/pyspark101/raw/stream"
dbutils.fs.rm(BASE, True)
for i in range(3):
    spark.range(i * 100, i * 100 + 100).withColumn("ts", F.expr("timestamp'2025-01-01 00:00:00' + make_interval(0,0,0,0,0, id, 0)")).write.mode("overwrite").json(f"{BASE}/in/batch{i}")

# COMMAND ----------
src = spark.readStream.schema("id LONG, ts TIMESTAMP").json(f"{BASE}/in/*")
agg = src.withWatermark("ts", "10 minutes").groupBy(F.window("ts", "30 minutes")).count()
q = (agg.writeStream.outputMode("append").trigger(availableNow=True)
        .option("checkpointLocation", f"{BASE}/ckpt").format("delta").toTable("workspace.pyspark101.stream_counts"))
q.awaitTermination()
display(spark.table("workspace.pyspark101.stream_counts").orderBy("window"))

# COMMAND ----------
# MAGIC %md ## What the checkpoint holds, and what append mode waits for
# COMMAND ----------
for f in dbutils.fs.ls(f"{BASE}/ckpt"): print(f.name)
print(dbutils.fs.head(f"{BASE}/ckpt/offsets/0"))
