# Databricks notebook source
# MAGIC %md # Chapter 15: Delta Lake. Use it, then open the log by hand
# COMMAND ----------
from pyspark.sql import functions as F
from delta.tables import DeltaTable
RAW = "/Volumes/workspace/pyspark101/raw"
T = "workspace.pyspark101.orders_delta"
o = (spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')
       .withColumns({"order_id": F.col("order_id").cast("int"), "customer_id": F.col("customer_id").cast("int"), "amount": F.col("amount").try_cast("double"), "status": F.lower(F.trim("status"))})
       .dropDuplicates(["order_id"]))

# COMMAND ----------
# MAGIC %md ## Create, append, update, delete: every write is a commit
# COMMAND ----------
spark.sql(f"DROP TABLE IF EXISTS {T}")
o.limit(1000).write.format("delta").mode("overwrite").saveAsTable(T)
o.limit(2000).subtract(o.limit(1000)).write.mode("append").saveAsTable(T)
spark.sql(f"UPDATE {T} SET status = 'shipped' WHERE status = 'ship ped'")
spark.sql(f"DELETE FROM {T} WHERE amount IS NULL")
display(spark.sql(f"DESCRIBE HISTORY {T}").select("version", "timestamp", "operation", "operationParameters", "operationMetrics"))

# COMMAND ----------
# MAGIC %md ## Time travel and RESTORE
# COMMAND ----------
print("v0 rows:", spark.sql(f"SELECT count(*) FROM {T} VERSION AS OF 0").first()[0], "| now:", spark.table(T).count())
spark.sql(f"RESTORE TABLE {T} TO VERSION AS OF 1")
print("after restore to v1:", spark.table(T).count())
display(spark.sql(f"DESCRIBE HISTORY {T}").select("version", "operation").limit(3))

# COMMAND ----------
# MAGIC %md ## Open the log by hand. A path-based table in a volume, so we can list the folder (managed table storage is hidden on Free Edition)
# COMMAND ----------
loc = f"{RAW}/delta_orders"; dbutils.fs.rm(loc, True)
o.limit(1000).write.format("delta").save(loc)                                     # commit 0
o.limit(1500).subtract(o.limit(1000)).write.format("delta").mode("append").save(loc)   # commit 1
spark.sql(f"UPDATE delta.`{loc}` SET status = 'shipped' WHERE status = 'ship ped'")     # commit 2
for f in dbutils.fs.ls(loc + "/_delta_log"): print(f.name, f.size)
print(dbutils.fs.head(loc + "/_delta_log/00000000000000000000.json", 3000))

# COMMAND ----------
print("data files:")
for f in dbutils.fs.ls(loc):
    if not f.name.startswith("_"): print(" ", f.name, f.size)
print(dbutils.fs.head(loc + "/_delta_log/00000000000000000002.json", 3000))     # the UPDATE: remove + add

# COMMAND ----------
# MAGIC %md ## Many commits: when does a checkpoint appear? (we count, we do not assume 10)
# COMMAND ----------
for i in range(14):
    spark.sql(f"INSERT INTO delta.`{loc}` SELECT * FROM delta.`{loc}` LIMIT 1")
print(sorted(f.name for f in dbutils.fs.ls(loc + "/_delta_log") if not f.name.endswith(".crc"))[-10:])
print(dbutils.fs.head(loc + "/_delta_log/_last_checkpoint") if any(f.name == "_last_checkpoint" for f in dbutils.fs.ls(loc + "/_delta_log")) else "no _last_checkpoint yet")

# COMMAND ----------
# MAGIC %md ## MERGE: upsert, and SCD type 2 pattern
# COMMAND ----------
upd = spark.createDataFrame([(1, "cancelled"), (999991, "pending")], "order_id INT, status STRING")
dt = DeltaTable.forName(spark, T)
(dt.alias("t").merge(upd.alias("s"), "t.order_id = s.order_id")
   .whenMatchedUpdate(set={"status": "s.status"}).whenNotMatchedInsert(values={"order_id": "s.order_id", "status": "s.status"}).execute())
display(spark.sql(f"DESCRIBE HISTORY {T}").select("version", "operation", "operationMetrics").limit(1))
dup = spark.createDataFrame([(2, "a"), (2, "b")], "order_id INT, status STRING")
try:
    dt.alias("t").merge(dup.alias("s"), "t.order_id = s.order_id").whenMatchedUpdate(set={"status": "s.status"}).execute()
except Exception as e:
    print("MERGE with duplicate source keys:", str(e)[:200])

# COMMAND ----------
# MAGIC %md ## Schema enforcement and evolution
# COMMAND ----------
extra = o.limit(3).withColumn("coupon", F.lit("X"))
try:
    extra.write.mode("append").saveAsTable(T)
except Exception as e:
    print("enforcement:", str(e)[:160])
extra.write.mode("append").option("mergeSchema", "true").saveAsTable(T); spark.table(T).printSchema()

# COMMAND ----------
# MAGIC %md ## Concurrency, VACUUM, retention
# COMMAND ----------
print(spark.sql(f"SHOW TBLPROPERTIES {T}").where("key like 'delta.%'").collect())
display(spark.sql(f"VACUUM {T} DRY RUN"))
try:
    spark.sql(f"VACUUM {T} RETAIN 0 HOURS")
except Exception as e:
    print("retention check:", str(e)[:200])
