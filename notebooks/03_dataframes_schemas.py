# Databricks notebook source
# MAGIC %md # Chapter 3: DataFrames and schemas
# COMMAND ----------
from pyspark.sql import Row
from pyspark.sql import functions as F, types as T
RAW = "/Volumes/workspace/pyspark101/raw"
print(spark.version)

# COMMAND ----------
# MAGIC %md ## Six ways to make a DataFrame
# COMMAND ----------
df1 = spark.createDataFrame([(1, "ana", 10.5), (2, "bo", None)], ["id", "name", "score"])          # list of tuples + names
df2 = spark.createDataFrame([Row(id=1, name="ana"), Row(id=2, name="bo")])                          # Rows
df3 = spark.createDataFrame([{"id": 1, "name": "ana"}])                                             # dicts
import pandas as pd
df4 = spark.createDataFrame(pd.DataFrame({"id": [1, 2], "name": ["ana", "bo"]}))                    # pandas
df5 = spark.range(5)                                                                                # one column: id
df6 = spark.sql("SELECT 1 AS id, 'ana' AS name")                                                    # SQL
for d in (df1, df2, df3, df4, df5, df6): d.printSchema()

# COMMAND ----------
# MAGIC %md ## Schemas: inferred, DDL string, StructType
# COMMAND ----------
inferred = spark.read.csv(f"{RAW}/orders.csv", header=True, inferSchema=True)
inferred.printSchema()          # note: amount has 'abc' so it falls back to string; order_date is a string

ddl = "order_id INT, customer_id INT, order_date STRING, amount STRING, status STRING, city STRING, note STRING"
explicit = spark.read.csv(f"{RAW}/orders.csv", header=True, schema=ddl)
explicit.printSchema()

struct = T.StructType([T.StructField("order_id", T.IntegerType()), T.StructField("customer_id", T.IntegerType()),
                       T.StructField("order_date", T.StringType()), T.StructField("amount", T.StringType()),
                       T.StructField("status", T.StringType()), T.StructField("city", T.StringType()),
                       T.StructField("note", T.StringType())])
spark.read.csv(f"{RAW}/orders.csv", header=True, schema=struct).printSchema()

# COMMAND ----------
# MAGIC %md ## Look at data: show, display, describe, summary, columns, dtypes
# COMMAND ----------
explicit.show(5, truncate=False)
display(explicit.limit(5))
explicit.describe("amount").show()
print(explicit.columns, explicit.dtypes[:3])

# COMMAND ----------
# MAGIC %md ## Types that bite: Decimal and the two timestamps
# COMMAND ----------
spark.sql("SELECT CAST(1.005 AS DECIMAL(10,2)) AS d, CAST(1.005 AS DOUBLE) AS dbl, CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE) AS double_sum, 0.1 + 0.2 AS literal_sum, CAST(0.1 AS DECIMAL(3,1)) + CAST(0.2 AS DECIMAL(3,1)) AS dec_sum").show()
spark.sql("SELECT TIMESTAMP '2025-03-09 02:30:00' AS ltz, TIMESTAMP_NTZ '2025-03-09 02:30:00' AS ntz").printSchema()
print("spark.sql.timestampType =", spark.conf.get("spark.sql.timestampType"))

# COMMAND ----------
# MAGIC %md ## RDDs: what they are, and why this cell fails on serverless
# COMMAND ----------
try:
    rdd = spark.sparkContext.parallelize(range(10))
    print(rdd.map(lambda x: x * 2).collect())
except Exception as e:
    print("serverless (Free Edition):", type(e).__name__, str(e)[:200])
