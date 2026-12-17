# Databricks notebook source
# MAGIC %md # More formats, types and UDF kinds
# MAGIC ORC, Avro, bucketBy, maps, VARIANT, Arrow UDFs, table functions, a Python data source, logging, plans.
# COMMAND ----------
import logging
from pyspark.sql import functions as F
RAW = "/Volumes/workspace/pyspark101/raw"
OUT = f"{RAW}/out"
results = {}
def check(name, fn):
    """Run one check and keep its result, or the error, so every section reports."""
    try:
        results[name] = str(fn())
    except Exception as e:
        results[name] = "ERROR: " + str(e).split("\n")[0][:220]
    print(name, "->", results[name])
orders = spark.read.csv(f"{RAW}/orders.csv", header=True, multiLine=True, escape='"')

# COMMAND ----------
# MAGIC %md ## ORC and Avro read and write like Parquet
# COMMAND ----------
def roundtrip(fmt):
    orders.write.format(fmt).mode("overwrite").save(f"{OUT}/orders_{fmt}")
    return spark.read.format(fmt).load(f"{OUT}/orders_{fmt}").count()
check("orc rows", lambda: roundtrip("orc"))
check("avro rows", lambda: roundtrip("avro"))

# COMMAND ----------
# MAGIC %md ## bucketBy: only with saveAsTable
# COMMAND ----------
check("bucketBy with save", lambda: orders.write.bucketBy(8, "customer_id").mode("overwrite").save(f"{OUT}/bucketed"))
check("bucketBy delta table", lambda: orders.write.bucketBy(8, "customer_id").mode("overwrite").saveAsTable("workspace.pyspark101.orders_bucketed"))
check("bucketBy parquet table", lambda: orders.write.format("parquet").bucketBy(8, "customer_id").mode("overwrite").saveAsTable("workspace.pyspark101.orders_bucketed_pq"))

# COMMAND ----------
# MAGIC %md ## Maps and VARIANT
# COMMAND ----------
m = spark.range(1).select(F.create_map(F.lit("city"), F.lit("Pune"), F.lit("tier"), F.lit("gold")).alias("props"))
check("map lookup", lambda: m.select(F.col("props")["city"]).first()[0])
check("map keys", lambda: m.select(F.map_keys("props")).first()[0])
check("map exploded", lambda: [tuple(r) for r in m.select(F.explode("props")).collect()])
v = spark.sql("""SELECT parse_json('{"user": {"id": 7}, "tags": ["a", "b"]}') AS v""")
check("variant field", lambda: v.selectExpr("variant_get(v, '$.user.id', 'int')").first()[0])
check("variant path", lambda: v.selectExpr("v:tags[1]::string").first()[0])

# COMMAND ----------
# MAGIC %md ## Arrow UDF and a table function
# COMMAND ----------
from pyspark.sql.functions import udf, udtf
with_tax = udf(lambda x: x * 1.13, "double", useArrow=True)
check("arrow udf", lambda: spark.range(3).select(with_tax(F.col("id").cast("double"))).collect()[2][0])

@udtf(returnType="word: string")
class SplitWords:
    def eval(self, text: str):
        for w in text.split():
            yield (w,)

check("udtf rows", lambda: [r.word for r in SplitWords(F.lit("one row in many out")).collect()])

# COMMAND ----------
# MAGIC %md ## Python Data Source: your own format in Python
# COMMAND ----------
from pyspark.sql.datasource import DataSource, DataSourceReader

class CountingSource(DataSource):
    @classmethod
    def name(cls):
        return "counting"
    def schema(self):
        return "n int"
    def reader(self, schema):
        return CountingReader()

class CountingReader(DataSourceReader):
    def read(self, partition):
        for i in range(5):
            yield (i,)

def custom_source():
    spark.dataSource.register(CountingSource)
    return [r.n for r in spark.read.format("counting").load().collect()]
check("python data source", custom_source)

# COMMAND ----------
# MAGIC %md ## Dataset is a Scala and Java idea
# COMMAND ----------
check("python has no Dataset class", lambda: hasattr(__import__("pyspark.sql", fromlist=["x"]), "Dataset"))

# COMMAND ----------
# MAGIC %md ## Logging instead of print
# COMMAND ----------
log = logging.getLogger("orders_job")
log.setLevel(logging.INFO)
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    log.addHandler(handler)
log.info("read %s rows", orders.count())

# COMMAND ----------
# MAGIC %md ## The cost of a plan: sizes Spark estimates
# COMMAND ----------
orders.join(spark.read.parquet(f"{RAW}/customers.parquet"), "customer_id").explain("cost")
orders.where("status = 'x'").explain("formatted")

# COMMAND ----------
import json
dbutils.notebook.exit(json.dumps(results))
