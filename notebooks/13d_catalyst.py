# Databricks notebook source
# MAGIC %md # Chapter 13d: Catalyst, phase by phase, with explain("extended")
# COMMAND ----------
from pyspark.sql import functions as F
RAW = "/Volumes/workspace/pyspark101/raw"
o = spark.read.csv(f"{RAW}/orders.csv", header=True, schema="order_id INT, customer_id INT, order_date STRING, amount DOUBLE, status STRING, city STRING, note STRING", multiLine=True, escape='"')
o.write.mode("overwrite").parquet(f"{RAW}/out/orders_pq"); p = spark.read.parquet(f"{RAW}/out/orders_pq")

# COMMAND ----------
# MAGIC %md ## 1 Parsed, analyzed, optimized, physical: four plans for one query
# COMMAND ----------
q = (p.select("order_id", "city", "amount", (F.lit(2) * F.lit(50)).alias("hundred")).where("amount > 100 + 100").where("city = 'Ottawa'").select("order_id", "amount"))
q.explain("extended")     # constants folded (100 + 100 -> 200), filters combined and pushed to the scan, unused columns pruned

# COMMAND ----------
# MAGIC %md ## 2 Column pruning and predicate pushdown into Parquet
# COMMAND ----------
p.where("city = 'Ottawa'").select("amount").explain("formatted")     # look at ReadSchema and PushedFilters

# COMMAND ----------
# MAGIC %md ## 3 The optimizer cannot see through a Python UDF
# COMMAND ----------
from pyspark.sql.functions import udf
is_ottawa = udf(lambda c: c == "Ottawa", "boolean")
p.where(is_ottawa("city")).select("amount").explain("formatted")      # no pushed filter, an extra Python evaluation step

# COMMAND ----------
# MAGIC %md ## 4 Join strategy chosen from size: broadcast vs sort-merge
# COMMAND ----------
c = spark.read.parquet(f"{RAW}/customers.parquet").dropDuplicates(["customer_id"])
p.join(c, "customer_id").explain()
p.join(c.hint("shuffle_merge"), "customer_id").explain()

# COMMAND ----------
# MAGIC %md ## 5 Whole-stage codegen and Photon in the physical plan
# COMMAND ----------
p.groupBy("city").agg(F.sum("amount")).explain("codegen") if False else p.groupBy("city").agg(F.sum("amount")).explain("formatted")
