# Databricks notebook source
# MAGIC %md # Chapter 2: what Databricks adds, and what serverless takes away
# COMMAND ----------
import json
results = {}
def check(name, fn):
    """Run one check and keep its result, or the error, so every cell reports."""
    try:
        results[name] = str(fn())
    except Exception as e:
        results[name] = "ERROR: " + str(e).split("\n")[0][:200]
    print(name, "->", results[name])

# COMMAND ----------
# MAGIC %md ## Where am I? Version, catalog, schema
# COMMAND ----------
check("spark version", lambda: spark.version)
check("current catalog and schema", lambda: tuple(spark.sql("SELECT current_catalog(), current_schema()").first()))
check("catalogs", lambda: [r[0] for r in spark.sql("SHOW CATALOGS").collect()])
check("objects in schema", lambda: [r.tableName for r in spark.sql("SHOW TABLES IN workspace.pyspark101").collect()][:8])
check("volumes", lambda: [r.volume_name for r in spark.sql("SHOW VOLUMES IN workspace.pyspark101").collect()])

# COMMAND ----------
# MAGIC %md ## A managed table: who owns the files?
# COMMAND ----------
spark.range(5).write.mode("overwrite").saveAsTable("workspace.pyspark101.tour")
info = {r.col_name: r.data_type for r in spark.sql("DESCRIBE TABLE EXTENDED workspace.pyspark101.tour").collect()}
check("table type", lambda: info.get("Type"))
check("table provider", lambda: info.get("Provider"))
detail = spark.sql("DESCRIBE DETAIL workspace.pyspark101.tour").first()
check("table format", lambda: detail["format"])

# COMMAND ----------
# MAGIC %md ## What serverless refuses
# COMMAND ----------
check("sparkContext", lambda: spark.sparkContext)
check("rdd", lambda: spark.range(3).rdd.count())
check("cache", lambda: spark.range(3).cache().count())
check("global temp view", lambda: spark.range(3).createOrReplaceGlobalTempView("tour_g"))
check("session time zone", lambda: spark.conf.get("spark.sql.session.timeZone"))
check("ansi", lambda: spark.conf.get("spark.sql.ansi.enabled"))
check("bad cast", lambda: spark.sql("SELECT CAST('abc' AS INT) AS n").first()[0])
def processing_time_trigger():
    stream = spark.readStream.table("workspace.pyspark101.tour")
    q = (stream.writeStream.trigger(processingTime="10 seconds")
         .option("checkpointLocation", "/Volumes/workspace/pyspark101/raw/out/_tour_ck")
         .toTable("workspace.pyspark101.tour_stream"))
    q.stop()
    return "started"
check("processingTime trigger", processing_time_trigger)

# COMMAND ----------
spark.sql("DROP TABLE IF EXISTS workspace.pyspark101.tour")
dbutils.notebook.exit(json.dumps(results))
