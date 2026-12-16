# Databricks notebook source
# MAGIC %md # Chapter 14: Pandas API on Spark
# COMMAND ----------
import pyspark.pandas as ps
from pyspark.sql import functions as F
RAW = "/Volumes/workspace/pyspark101/raw"
psdf = ps.read_csv(f"{RAW}/orders.csv", header=0, escapechar='"') if False else ps.DataFrame(spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"').select("order_id", "city", "amount").where("amount rlike '^[0-9.]+$'").withColumn("amount", F.col("amount").cast("double")))
print(type(psdf), ps.get_option("compute.default_index_type"), ps.get_option("compute.ordered_head"), ps.get_option("compute.max_rows"))
psdf.head(3)

# COMMAND ----------
print(psdf.groupby("city")["amount"].mean().sort_index())
print(psdf.sort_values("amount", ascending=False).head(3))
psdf.spark.explain()

# COMMAND ----------
# MAGIC %md ## Conversions and the traps
# COMMAND ----------
sdf = psdf.to_spark()                        # index is dropped unless index_col is given
print(sdf.columns)
back = sdf.pandas_api(); print(type(back), back.head(3).to_pandas().index.tolist())
small = psdf.head(5).to_pandas(); print(type(small))
try:
    ps.DataFrame({"a": [1, 2]}) + ps.DataFrame({"a": [3, 4]})
    print("ops_on_diff_frames default:", ps.get_option("compute.ops_on_diff_frames"))
except Exception as e:
    print("different frames:", str(e)[:200])
