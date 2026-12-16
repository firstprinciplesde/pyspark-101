# Databricks notebook source
# MAGIC %md # Chapters 8, 9, 10: aggregation, windows, joins, SQL, UDFs
# COMMAND ----------
from pyspark.sql import functions as F, Window
RAW = "/Volumes/workspace/pyspark101/raw"
o = (spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')
       .withColumns({"amount": F.col("amount").try_cast("double"), "status": F.lower(F.trim("status")), "order_id": F.col("order_id").cast("int"), "customer_id": F.col("customer_id").cast("int")})
       .withColumn("d", F.coalesce(F.expr("try_to_date(order_date,'yyyy-MM-dd')"), F.expr("try_to_date(order_date,'dd/MM/yyyy')"), F.expr("try_to_date(order_date,'MMM dd, yyyy')")))
       .dropDuplicates(["order_id"]))
o.createOrReplaceTempView("orders")

# COMMAND ----------
# MAGIC %md ## 8: aggregation
# COMMAND ----------
o.groupBy("city").agg(F.count("*").alias("n"), F.countDistinct("customer_id").alias("customers"), F.approx_count_distinct("customer_id").alias("approx"),
                      F.sum("amount").alias("total"), F.avg("amount").alias("avg"), F.max("amount"), F.first("status", ignorenulls=True)).show()
o.groupBy("city", "status").count().where("count > 1000").show(3)               # filter after aggregation = HAVING
print("count(*) vs count(col):", o.count(), o.select(F.count("amount")).first()[0])
o.rollup("city", "status").count().orderBy("city", "status").show(8); print("cube sets = 2^N, rollup sets = N+1")
o.groupBy("city").pivot("status", ["shipped", "pending", "cancelled", "returned"]).sum("amount").show()
wide = o.groupBy("city").pivot("status", ["shipped", "pending"]).count()
wide.unpivot("city", ["shipped", "pending"], "status", "n").show(4)

# COMMAND ----------
# MAGIC %md ## 8: windows. Top N per group, running total, default frame (test), lag
# COMMAND ----------
w = Window.partitionBy("city").orderBy(F.desc("amount"))
o.withColumn("rn", F.row_number().over(w)).where("rn <= 3").select("city", "order_id", "amount", "rn").orderBy("city", "rn").show(6)
o.select("city", "amount", F.rank().over(w).alias("rk"), F.dense_rank().over(w).alias("drk")).where("rk <= 2").show(4)
wd = Window.partitionBy("customer_id").orderBy("d")
o.select("customer_id", "d", "amount", F.lag("amount").over(wd).alias("prev"), F.sum("amount").over(wd).alias("running_default_frame"),
         F.sum("amount").over(wd.rowsBetween(Window.unboundedPreceding, Window.currentRow)).alias("running_rows")).where("customer_id = 7").show()
latest = o.withColumn("rn", F.row_number().over(Window.partitionBy("customer_id").orderBy(F.desc("d"), F.desc("order_id")))).where("rn = 1")
print("latest order per customer:", latest.count())

# COMMAND ----------
# MAGIC %md ## 9: joins
# COMMAND ----------
cust = spark.read.parquet(f"{RAW}/customers.parquet")
print("customers rows vs distinct ids:", cust.count(), cust.select("customer_id").distinct().count())     # duplicates multiply rows in a join
for how in ("inner", "left", "right", "full", "left_semi", "left_anti", "cross"):
    if how == "cross": r = o.limit(100).crossJoin(cust.limit(100)).count()
    else: r = o.join(cust.dropDuplicates(["customer_id"]), "customer_id", how).count()
    print(how, r)
print("join on duplicates (wrong):", o.join(cust, "customer_id").count(), " after dedupe (right):", o.join(cust.dropDuplicates(["customer_id"]), "customer_id").count())
# NULL keys never match, even with each other
spark.createDataFrame([(None, "a")], "k INT, v STRING").join(spark.createDataFrame([(None, "b")], "k INT, w STRING"), "k").show()
spark.createDataFrame([(None, "a")], "k INT, v STRING").alias("l").join(spark.createDataFrame([(None, "b")], "k INT, w STRING").alias("r"), F.col("l.k").eqNullSafe(F.col("r.k"))).show()
o.join(F.broadcast(cust.dropDuplicates(["customer_id"])), "customer_id").explain()
a = o.select("customer_id").limit(5); b = o.select("customer_id").limit(5)
print("union:", a.union(b).count(), "unionByName:", a.unionByName(b).count(), "intersect:", a.intersect(b).count(), "except:", a.exceptAll(b).count())

# COMMAND ----------
# MAGIC %md ## 10: SQL, views, CTEs, QUALIFY, UDFs
# COMMAND ----------
spark.sql("""
WITH monthly AS (SELECT city, date_trunc('month', d) AS m, sum(amount) AS total FROM orders GROUP BY 1, 2)
SELECT city, m, total FROM monthly QUALIFY row_number() OVER (PARTITION BY city ORDER BY total DESC) = 1
""").show()
import time, pandas as pd
from pyspark.sql.functions import udf, pandas_udf
@udf("double")
def py_tax(x): return None if x is None else x * 1.13
@pandas_udf("double")
def pd_tax(s: pd.Series) -> pd.Series: return s * 1.13
for name, col in (("builtin", F.col("amount") * 1.13), ("python udf", py_tax("amount")), ("pandas udf", pd_tax("amount"))):
    ts = []
    for _ in range(3):
        t = time.perf_counter(); o.select(F.sum(col)).collect(); ts.append(time.perf_counter() - t)
    print(f"{name:12} median {sorted(ts)[1]:.2f}s")
