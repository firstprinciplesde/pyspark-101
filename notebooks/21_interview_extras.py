# Databricks notebook source
# MAGIC %md # Extras: the topics interviews and the exam add
# MAGIC SQL on files, file filters, epoch time, column helpers, arrays, the catalog, iterating, overwrite rules,
# MAGIC join plans, approximate aggregates, checkpoints, logging and streaming deduplication and joins.
# COMMAND ----------
import json, io, contextlib
from pyspark.sql import functions as F
from pyspark.sql.window import Window
RAW = "/Volumes/workspace/pyspark101/raw"
OUT = f"{RAW}/out/extras"
results = {}
def check(name, fn):
    """Run one check and keep its result, or the error, so every section reports."""
    try:
        results[name] = str(fn())[:600]
    except Exception as e:
        results[name] = "ERROR: " + str(e).split("\n")[0][:220]
    print(name, "->", results[name])
def plan(df, mode="simple"):
    b = io.StringIO()
    with contextlib.redirect_stdout(b):
        df.explain(mode)
    return b.getvalue()
def join_ops(df):
    return [w for w in ["PhotonBroadcastHashJoin", "BroadcastHashJoin", "PhotonShuffledHashJoin", "ShuffledHashJoin", "SortMergeJoin", "PhotonBroadcastNestedLoopJoin", "BroadcastNestedLoopJoin", "CartesianProduct"] if w in plan(df)]
orders = spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')
check("columns", lambda: orders.columns)

# COMMAND ----------
# MAGIC %md ## SQL straight on files, and file filters
# COMMAND ----------
orders.limit(1000).write.mode("overwrite").parquet(f"{OUT}/sqlfiles/a")
orders.limit(500).write.mode("overwrite").parquet(f"{OUT}/sqlfiles/a/nested")
check("sql on parquet", lambda: spark.sql(f"SELECT count(*) FROM parquet.`{OUT}/sqlfiles/a`").first()[0])
check("sql on csv", lambda: spark.sql(f"SELECT * FROM csv.`{RAW}/orders.csv`").columns[:3])
check("recursiveFileLookup", lambda: spark.read.option("recursiveFileLookup", "true").parquet(f"{OUT}/sqlfiles/a").count())
dbutils.fs.put(f"{OUT}/glob/keep.csv", "a\n1\n2", True)
dbutils.fs.put(f"{OUT}/glob/skip.txt", "a\n3", True)
check("pathGlobFilter *.csv", lambda: spark.read.option("pathGlobFilter", "*.csv").option("header", True).csv(f"{OUT}/glob").count())
check("modifiedBefore 2020", lambda: spark.read.option("modifiedBefore", "2020-01-01T00:00:00").parquet(f"{OUT}/sqlfiles/a").count())

# COMMAND ----------
# MAGIC %md ## Epoch time and parts of a date
# COMMAND ----------
t = spark.sql("SELECT timestamp'2026-03-09 14:30:00' AS ts")
check("unix_timestamp", lambda: t.select(F.unix_timestamp("ts")).first()[0])
check("from_unixtime", lambda: spark.range(1).select(F.from_unixtime(F.lit(1773066600), "yyyy-MM-dd HH:mm")).first()[0])
check("date parts", lambda: t.select(F.year("ts"), F.month("ts"), F.dayofweek("ts"), F.date_part(F.lit("HOUR"), "ts"), F.date_trunc("month", "ts")).first())

# COMMAND ----------
# MAGIC %md ## Column helpers
# COMMAND ----------
h = spark.createDataFrame([(5, None, 9, "  ab  ", "order-42")], "a int, b int, c int, s string, code string")
check("when no otherwise", lambda: h.select(F.when(F.col("a") > 10, "big")).first()[0])
check("greatest least skip null", lambda: tuple(h.select(F.greatest("a", "b", "c"), F.least("a", "b", "c")).first()))
check("trim lpad", lambda: tuple(h.select(F.trim("s"), F.lpad(F.col("a").cast("string"), 4, "0")).first()))
check("regexp_extract", lambda: tuple(h.select(F.regexp_extract("code", r"(\d+)", 1), F.regexp_extract("code", r"(x+)", 1)).first()))
check("isin between like rlike", lambda: tuple(h.select(F.col("a").isin(1, 5), F.col("a").between(5, 6), F.col("code").like("order-%"), F.col("code").rlike("[0-9]+$")).first()))

# COMMAND ----------
# MAGIC %md ## Arrays
# COMMAND ----------
a = spark.sql("SELECT array(10, 20, 30) AS xs, cast(array() AS array<int>) AS empty")
check("element_at 1 and -1", lambda: tuple(a.select(F.element_at("xs", 1), F.element_at("xs", -1)).first()))
check("element_at 0", lambda: a.select(F.element_at("xs", 0)).first()[0])
check("posexplode", lambda: [tuple(r) for r in a.select(F.posexplode("xs")).collect()])
check("higher order", lambda: tuple(a.select(F.transform("xs", lambda x: x * 2), F.filter("xs", lambda x: x > 10), F.aggregate("xs", F.lit(0), lambda acc, x: acc + x)).first()))

# COMMAND ----------
# MAGIC %md ## Catalog, views, iterating
# COMMAND ----------
check("current catalog and db", lambda: (spark.catalog.currentCatalog(), spark.catalog.currentDatabase()))
check("listTables", lambda: [x.name for x in spark.catalog.listTables("workspace.pyspark101")][:8])
check("tableExists", lambda: spark.catalog.tableExists("workspace.pyspark101.nope"))
check("toLocalIterator", lambda: sum(1 for _ in orders.limit(2000).toLocalIterator()))
check("foreachPartition", lambda: orders.limit(10).foreachPartition(lambda rows: None))
def new_session():
    s2 = spark.newSession()
    orders.createOrReplaceTempView("v_here")
    return s2.catalog.tableExists("v_here")
check("newSession sees temp view", new_session)

# COMMAND ----------
# MAGIC %md ## Summaries and approximate numbers
# COMMAND ----------
amt = orders.select("status", F.expr("try_cast(amount AS double)").alias("amount"), "customer_id", "city")
check("summary", lambda: [tuple(r) for r in amt.select("amount").summary().collect()])
check("distinct exact vs approx", lambda: tuple(amt.select(F.countDistinct("customer_id"), F.approx_count_distinct("customer_id")).first()))
check("percentile_approx", lambda: amt.select(F.percentile_approx("amount", [0.5, 0.95])).first()[0])
check("ntile", lambda: [tuple(r) for r in spark.range(8).select("id", F.ntile(4).over(Window.orderBy("id")).alias("q")).collect()])

# COMMAND ----------
# MAGIC %md ## Overwrite rules: insertInto by position, dynamic partitions
# COMMAND ----------
spark.sql("CREATE OR REPLACE TABLE workspace.pyspark101.pos (name string, city string)")
def by_position():
    spark.createDataFrame([("Pune", "Asha")], "city string, name string").write.insertInto("workspace.pyspark101.pos")
    return tuple(spark.table("workspace.pyspark101.pos").first())
check("insertInto by position", by_position)
def overwrite_mode(mode):
    spark.sql("CREATE OR REPLACE TABLE workspace.pyspark101.parts (id int, day string) PARTITIONED BY (day)")
    spark.sql("INSERT INTO workspace.pyspark101.parts VALUES (1,'mon'), (2,'tue')")
    w = spark.createDataFrame([(3, "tue")], "id int, day string").write.mode("overwrite")
    if mode == "dynamic":
        w = w.option("partitionOverwriteMode", "dynamic")
    w.insertInto("workspace.pyspark101.parts")
    return sorted(tuple(r) for r in spark.table("workspace.pyspark101.parts").collect())
check("insertInto overwrite static", lambda: overwrite_mode("static"))
check("insertInto overwrite dynamic", lambda: overwrite_mode("dynamic"))
check("sortWithinPartitions", lambda: plan(orders.sortWithinPartitions("city")).count("Exchange"))
check("orderBy exchange", lambda: plan(orders.orderBy("city")).count("Exchange"))

# COMMAND ----------
# MAGIC %md ## Join plans
# COMMAND ----------
big = spark.range(1_000_000).withColumnRenamed("id", "k")
small = spark.range(100).withColumnRenamed("id", "k")
check("equi join auto", lambda: join_ops(big.join(small, "k")))
check("merge hint", lambda: join_ops(big.join(small.hint("merge"), "k")))
check("shuffle_hash hint", lambda: join_ops(big.join(small.hint("shuffle_hash"), "k")))
s2 = small.withColumnRenamed("k", "j")
check("non-equi join", lambda: join_ops(big.join(s2, F.col("k") < F.col("j"))))
check("cross join", lambda: join_ops(big.crossJoin(big.withColumnRenamed("k", "j"))))

# COMMAND ----------
# MAGIC %md ## Checkpoints
# COMMAND ----------
check("localCheckpoint", lambda: orders.limit(100).localCheckpoint().count())
check("checkpoint", lambda: orders.limit(100).checkpoint().count())

# COMMAND ----------
# MAGIC %md ## Structured logging from Python
# COMMAND ----------
def log():
    from pyspark.logger import PySparkLogger
    logger = PySparkLogger.getLogger("orders_job")
    buf = io.StringIO()
    import logging
    logger.addHandler(logging.StreamHandler(buf))
    logger.warning("rows quarantined", count=9684)
    return buf.getvalue().strip() or "written to console"
check("PySparkLogger", log)

# COMMAND ----------
# MAGIC %md ## Streaming: deduplication and a stream-static join
# COMMAND ----------
dbutils.fs.rm(f"{OUT}/stream", True)
events = [{"id": 1, "city": "Pune", "ts": "2026-03-09 10:00:00"}, {"id": 1, "city": "Pune", "ts": "2026-03-09 10:00:05"}, {"id": 2, "city": "Delhi", "ts": "2026-03-09 10:01:00"}]
dbutils.fs.put(f"{OUT}/stream/in/a.json", "\n".join(json.dumps(e) for e in events), True)
def stream():
    return spark.readStream.schema("id int, city string, ts timestamp").json(f"{OUT}/stream/in")
def run(df, name):
    q = df.writeStream.format("delta").option("checkpointLocation", f"{OUT}/stream/{name}_cp").trigger(availableNow=True).start(f"{OUT}/stream/{name}")
    q.awaitTermination()
    return spark.read.format("delta").load(f"{OUT}/stream/{name}").count()
check("dedupe by id, no watermark", lambda: run(stream().dropDuplicates(["id"]), "plain"))
check("dedupe within watermark", lambda: run(stream().withWatermark("ts", "10 minutes").dropDuplicatesWithinWatermark(["id"]), "wm"))
dim = spark.createDataFrame([("Pune", "west"), ("Delhi", "north")], "city string, region string")
check("stream static join", lambda: run(stream().join(dim, "city"), "join"))

# COMMAND ----------
dbutils.notebook.exit(json.dumps(results))
