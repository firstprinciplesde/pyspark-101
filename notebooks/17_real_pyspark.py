# Databricks notebook source
# MAGIC %md # Chapter 17: writing real PySpark: a function you can test, widgets, secrets, and shared variables
# COMMAND ----------
from pyspark.sql import DataFrame, functions as F
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual

def clean_status(df: DataFrame) -> DataFrame:
    """Pure function: DataFrame in, DataFrame out. No reads, no writes: that is what makes it testable."""
    return df.withColumn("status", F.lower(F.regexp_replace(F.trim("status"), r"\s+", "")))

# COMMAND ----------
src = spark.createDataFrame([(1, " Shipped "), (2, "ship ped"), (3, "PENDING")], "id INT, status STRING")
want = spark.createDataFrame([(1, "shipped"), (2, "shipped"), (3, "pending")], "id INT, status STRING")
assertDataFrameEqual(src.transform(clean_status), want); assertSchemaEqual(src.transform(clean_status).schema, want.schema); print("test passed")
try:
    assertDataFrameEqual(src, want)
except AssertionError as e:
    print("a failing test prints a diff:\n", str(e)[:400])

# COMMAND ----------
# MAGIC %md ## widgets, the parameter pattern for jobs
# COMMAND ----------
dbutils.widgets.text("run_date", "2025-01-01", "Run date"); dbutils.widgets.dropdown("mode", "append", ["append", "overwrite"], "Write mode")
print(dbutils.widgets.get("run_date"), dbutils.widgets.get("mode"))
dbutils.widgets.removeAll()

# COMMAND ----------
# MAGIC %md ## config, accumulators and broadcast variables on serverless (RDD and sparkContext are not available)
# COMMAND ----------
for key in ("spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled", "spark.sql.ansi.enabled", "spark.sql.cbo.enabled"):
    try: print(key, "=", spark.conf.get(key))
    except Exception as e: print(key, "->", str(e)[:80])
try: spark.sparkContext.accumulator(0)
except Exception as e: print("accumulator:", type(e).__name__)

# COMMAND ----------
# MAGIC %md ## idempotent writes: running the job twice must not double the data
# COMMAND ----------
T = "workspace.pyspark101.daily_orders"
spark.sql(f"DROP TABLE IF EXISTS {T}")
day = spark.createDataFrame([("2025-01-01", 10), ("2025-01-01", 20)], "d STRING, amount INT")
for _ in range(2):
    day.write.mode("overwrite").option("replaceWhere", "d = '2025-01-01'").saveAsTable(T) if spark.catalog.tableExists(T) else day.write.saveAsTable(T)
print("rows after two runs:", spark.table(T).count())
