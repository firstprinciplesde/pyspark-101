"""Chapter 11: how many Spark jobs does each action start? Measured, not remembered.
Run:  python local/11_actions.py   (needs ./out from data/make_data.py, or set PYSPARK101_DATA)"""
import os
from common import get_spark, jobs_run, DATA
from pyspark.sql import functions as F

spark = get_spark("ch11-actions")
orders = spark.read.csv(os.path.join(DATA, "orders.csv"), header=True, inferSchema=False)
big = orders.withColumn("amount", F.col("amount").try_cast("double")).where(F.col("amount") > 100)

tests = {
    "transformation only (where, withColumn)": lambda: orders.where("status = 'pending'"),
    "count()": lambda: big.count(),
    "show(5)": lambda: big.show(5, False),
    "take(5)": lambda: big.take(5),
    "first()": lambda: big.first(),
    "head(5)": lambda: big.head(5),
    "collect() of 3 rows": lambda: big.limit(3).collect(),
    "toPandas() of 3 rows": lambda: big.limit(3).toPandas(),
    "isEmpty()": lambda: big.isEmpty(),
    "foreach(no-op)": lambda: big.limit(10).foreach(lambda r: None),
    "write parquet": lambda: big.write.mode("overwrite").parquet("/tmp/pyspark101-ch11-out"),
    "describe().show()": lambda: big.describe("amount").show(),
    "orderBy().show(3)": lambda: big.orderBy("amount").show(3),
    "groupBy().count().show()": lambda: big.groupBy("status").count().show(),
}
print(f"{'action':45} jobs  seconds")
for name, fn in tests.items():
    _, n, dt = jobs_run(spark, fn)
    print(f"{name:45} {n:4}  {dt:6.2f}")
print("Spark UI: http://localhost:4040 (open it now, press Enter to stop)")
input() if __import__("sys").stdin.isatty() else None
