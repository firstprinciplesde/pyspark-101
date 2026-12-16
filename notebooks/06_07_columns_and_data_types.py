# Databricks notebook source
# MAGIC %md # Chapters 6 and 7: columns, and each kind of data
# COMMAND ----------
from pyspark.sql import functions as F, Window
RAW = "/Volumes/workspace/pyspark101/raw"
o = spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')

# COMMAND ----------
# MAGIC %md ## Chapter 6: select, withColumn, filter, rename, drop, when
# COMMAND ----------
o.select("order_id", F.col("amount").try_cast("double").alias("amount")).show(3)   # ANSI is on: .cast("double") would FAIL on the value abc
o.selectExpr("order_id", "try_cast(amount as double) as amount", "upper(city) as city").show(3)
o2 = (o.withColumns({"amount": F.col("amount").try_cast("double"), "status": F.lower(F.trim("status"))})
        .withColumnRenamed("note", "delivery_note").drop("city"))
o2.where((F.col("amount").between(100, 200)) & F.col("status").isin("shipped", "pending")).show(3)
o2.select("*", F.when(F.col("amount") > 500, "big").when(F.col("amount") > 100, "mid").otherwise("small").alias("size")).show(3)
o2.dropDuplicates(["order_id"]).count(), o2.distinct().count()       # key duplicates vs whole-row duplicates

# COMMAND ----------
# MAGIC %md ## Four ways to reference a column (and where each breaks)
# COMMAND ----------
a = o2.alias("a"); b = o2.alias("b")
a.select(F.col("a.order_id")).show(1)           # qualified by alias, needed after a self-join
o2.select(o2.order_id, o2["amount"], F.col("status"), "city_missing" if False else "status").show(1)

# COMMAND ----------
# MAGIC %md ## Chapter 7a: numbers
# COMMAND ----------
spark.sql("SELECT 7/2 AS div, 7 DIV 2 AS intdiv, round(2.5) AS r25, round(3.5) AS r35, bround(2.5) AS b25, CAST('NaN' AS DOUBLE) = CAST('NaN' AS DOUBLE) AS nan_eq").show()
try:
    spark.sql("SELECT CAST('abc' AS INT)").show()
except Exception as e:
    print("ANSI on:", str(e)[:120])
spark.sql("SELECT try_cast('abc' AS INT) AS safe").show()
try:
    spark.sql("SELECT 2147483647 + 1").show()
except Exception as e:
    print("overflow:", str(e)[:120])

# COMMAND ----------
# MAGIC %md ## 7b: strings
# COMMAND ----------
o2.select(F.concat_ws("-", "order_id", "status").alias("k"), F.regexp_replace("status", "\\s+", "").alias("clean"),
          F.regexp_extract("delivery_note", "(\\w+)$", 1).alias("last_word"), F.split("delivery_note", ",").alias("parts"),
          F.lpad(F.col("order_id").cast("string"), 8, "0").alias("padded"), F.length("delivery_note")).show(5, False)

# COMMAND ----------
# MAGIC %md ## 7c: dates. Three formats in one column, and what a bad value does (test the ANSI conflict in the docs)
# COMMAND ----------
d = o2.select("order_date").distinct().limit(8); d.show()
for expr in ("to_date(order_date, 'yyyy-MM-dd')", "to_date(order_date, 'dd/MM/yyyy')", "to_date(order_date, 'MMM dd, yyyy')", "try_to_date(order_date, 'yyyy-MM-dd')"):
    try:
        print(expr, o2.select(F.expr(expr).alias("d")).where("d is not null").count())
    except Exception as e:
        print(expr, "->", type(e).__name__, str(e)[:100])
parsed = o2.withColumn("d", F.coalesce(F.expr("try_to_date(order_date, 'yyyy-MM-dd')"), F.expr("try_to_date(order_date, 'dd/MM/yyyy')"), F.expr("try_to_date(order_date, 'MMM dd, yyyy')")))
parsed.select("order_date", "d", F.datediff(F.current_date(), "d").alias("age_days"), F.date_add("d", 30), F.add_months("d", 1), F.date_trunc("month", "d").alias("m")).show(5)
print("unparsed:", parsed.where("d is null").count())
spark.sql("SELECT timestamp'2025-03-09 12:00:00' AS ts, from_utc_timestamp(timestamp'2025-03-09 12:00:00', 'America/Toronto') AS toronto").show(truncate=False)

# COMMAND ----------
# MAGIC %md ## 7d: nulls
# COMMAND ----------
spark.sql("SELECT NULL = NULL AS eq, NULL <=> NULL AS safe_eq, 1 IN (1, NULL) AS in_hit, 2 IN (1, NULL) AS in_miss, 2 NOT IN (1, NULL) AS not_in").show()
parsed.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in parsed.columns]).show()    # null count per column
o.where(F.col("amount").isin("", "NULL", "N/A", "null")).count()                                   # NULL spellings are strings, not nulls

# COMMAND ----------
# MAGIC %md ## 7e: arrays, structs, maps, JSON
# COMMAND ----------
ev = spark.read.json(f"{RAW}/events.json")
ex = ev.select("event_id", F.explode_outer("items").alias("it")).select("event_id", "it.sku", "it.qty")
ex.show(5)
ev.select("event_id", F.size("items").alias("n"), F.array_contains(F.transform("items", lambda x: x.sku), "SKU001").alias("has001")).show(3)
ev.groupBy(F.col("user.country")).agg(F.collect_set("device.os").alias("oses")).show()
ev.select(F.to_json(F.struct("event_id", "device")).alias("j")).select(F.from_json("j", "event_id INT, device STRUCT<os: STRING, version: STRING>").alias("p")).select("p.*").show(2)
ev.select(F.get_json_object(F.to_json("properties"), "$.campaign").alias("campaign")).groupBy("campaign").count().show()
