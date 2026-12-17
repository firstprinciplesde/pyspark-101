# Databricks notebook source
# MAGIC %md # Chapter 15f: the Delta Python API, one call at a time
# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
S = "workspace.pyspark101"; T = f"{S}.api_demo"
spark.sql(f"DROP TABLE IF EXISTS {T}")
spark.sql(f"DROP TABLE IF EXISTS {T}_stream")
dbutils.fs.rm("/Volumes/workspace/pyspark101/raw/ckpt_api", True)   # a re-created source table needs a fresh checkpoint

# COMMAND ----------
# MAGIC %md ## Create with a builder: columns, a generated column, comment, properties (identity columns: SQL only, shown in the next cell)
# COMMAND ----------
(DeltaTable.createOrReplace(spark).tableName(T)
   .addColumn("customer_id", "INT").addColumn("amount", "DOUBLE").addColumn("order_ts", "TIMESTAMP")
   .addColumn("order_date", "DATE", generatedAlwaysAs="CAST(order_ts AS DATE)")
   .property("delta.enableChangeDataFeed", "true").comment("api demo").execute())
spark.sql(f"ALTER TABLE {T} ADD CONSTRAINT positive_amount CHECK (amount >= 0)")
spark.sql(f"INSERT INTO {T} (customer_id, amount, order_ts) VALUES (1, 10.0, '2025-01-01 10:00:00'), (2, 20.0, '2025-01-02 11:00:00')")
spark.table(T).show()
try: spark.sql(f"INSERT INTO {T} (customer_id, amount, order_ts) VALUES (3, -5, '2025-01-03 00:00:00')")
except Exception as e: print("constraint:", str(e)[:140])

# COMMAND ----------
# MAGIC %md ## DeltaTable: update, delete, merge with every clause
# COMMAND ----------
dt = DeltaTable.forName(spark, T)
dt.update("customer_id = 1", {"amount": F.expr("amount * 1.1")})
src = spark.createDataFrame([(2, 25.0, "2025-01-02 11:00:00"), (9, 90.0, "2025-02-01 09:00:00"), (1, 0.0, "2025-01-01 10:00:00")], "customer_id INT, amount DOUBLE, order_ts STRING").withColumn("order_ts", F.col("order_ts").cast("timestamp"))
(dt.alias("t").merge(src.alias("s"), "t.customer_id = s.customer_id")
   .whenMatchedDelete(condition="s.amount = 0")
   .whenMatchedUpdate(set={"amount": "s.amount"})
   .whenNotMatchedInsert(values={"customer_id": "s.customer_id", "amount": "s.amount", "order_ts": "s.order_ts"})
   .whenNotMatchedBySourceDelete(condition="t.customer_id > 100").execute())
spark.table(T).show()

# COMMAND ----------
# MAGIC %md ## history, detail, restore, clone, vacuum, optimize
# COMMAND ----------
dt.history().select("version", "operation", "operationMetrics").show(truncate=60)
dt.detail().select("format", "numFiles", "sizeInBytes", "properties").show(truncate=60)
dt.optimize().executeCompaction()
dt.restoreToVersion(3)   # version 1 is before any data was written: restoring to it would empty the table
spark.sql(f"CREATE OR REPLACE TABLE {T}_clone SHALLOW CLONE {T}")
dt.vacuum()   # default retention 7 days, safe

# COMMAND ----------
# MAGIC %md ## Change Data Feed and streaming from a Delta table
# COMMAND ----------
spark.read.option("readChangeFeed", "true").option("startingVersion", 1).table(T).select("customer_id", "amount", "_change_type", "_commit_version").show()
sq = spark.readStream.table(T).writeStream.trigger(availableNow=True).option("checkpointLocation", f"/Volumes/workspace/pyspark101/raw/ckpt_api").toTable(f"{T}_stream")
sq.awaitTermination(); print(spark.table(f"{T}_stream").count())

# COMMAND ----------
# MAGIC %md ## Convert a Parquet folder to Delta, and read a path
# COMMAND ----------
PQ = "/Volumes/workspace/pyspark101/raw/out/to_convert"      # its own folder, rebuilt every run
dbutils.fs.rm(PQ, True); spark.table(T).write.parquet(PQ)
DeltaTable.convertToDelta(spark, f"parquet.`{PQ}`")
print(DeltaTable.isDeltaTable(spark, PQ))
