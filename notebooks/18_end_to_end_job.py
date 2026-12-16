# Databricks notebook source
# MAGIC %md # Chapter 18: the end-to-end job. Messy CSV + JSON + Parquet in, a clean Delta table and a data-quality report out
# COMMAND ----------
from pyspark.sql import functions as F, Window
RAW = "/Volumes/workspace/pyspark101/raw"; SCHEMA = "workspace.pyspark101"

# COMMAND ----------
# 1. read with explicit schema and a corrupt-record column
orders_schema = "order_id INT, customer_id INT, order_date STRING, amount STRING, status STRING, city STRING, note STRING"
orders = spark.read.csv(f"{RAW}/orders.csv", header=True, schema=orders_schema, multiLine=True, escape='"').select("*", "_metadata.file_name")
events = spark.read.json(f"{RAW}/events.json")
customers = spark.read.parquet(f"{RAW}/customers.parquet")

# COMMAND ----------
# 2. clean: types, dates in three formats, status, NULL spellings, duplicates (keep the latest by date)
d = F.coalesce(*[F.expr(f"try_to_date(order_date, '{f}')") for f in ("yyyy-MM-dd", "dd/MM/yyyy", "MMM dd, yyyy")])
clean = (orders.withColumns({"order_date": d, "amount": F.col("amount").try_cast("double"),
                             "status": F.lower(F.regexp_replace(F.trim("status"), r"\s+", "")),
                             "note": F.when(F.col("note").isin("", "NULL", "N/A", "null"), None).otherwise(F.col("note"))})
         .withColumn("rn", F.row_number().over(Window.partitionBy("order_id").orderBy(F.desc("order_date"))))
         .where("rn = 1").drop("rn"))
bad = clean.where("order_date is null or amount is null")

# COMMAND ----------
# 3. enrich: dedupe the lookup, broadcast it, flatten the events into per-customer counts
cust = customers.dropDuplicates(["customer_id"])
ev = events.select(F.col("user.id").alias("customer_id"), F.explode_outer("items").alias("it")).groupBy("customer_id").agg(F.count("it").alias("items_viewed"))
final = clean.join(F.broadcast(cust), "customer_id", "left").join(ev, "customer_id", "left")

# COMMAND ----------
# 4. checks before the write: the job fails loudly instead of loading bad data
n_in, n_out = orders.count(), final.count()
dups = n_in - clean.count()
assert n_out == clean.count(), "join changed the row count (duplicate keys in a lookup?)"
assert bad.count() / n_out < 0.10, "more than 10% bad rows"
print({"read": n_in, "after dedupe": clean.count(), "dups removed": dups, "bad rows": bad.count(), "final": n_out})

# COMMAND ----------
# 5. write: Delta, idempotent (overwrite of what this run owns), plus the quarantine table for bad rows
final.write.mode("overwrite").saveAsTable(f"{SCHEMA}.orders_clean")
bad.write.mode("overwrite").saveAsTable(f"{SCHEMA}.orders_quarantine")
display(spark.sql(f"SELECT status, count(*) n, round(sum(amount),0) total FROM {SCHEMA}.orders_clean GROUP BY status ORDER BY n DESC"))
