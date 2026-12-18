"""Chapter 14: Catalyst, in detail. Trees, rules, the four phases, which rules fired, turning rules off, generated code.
Runs on plain local Spark (a laptop or Colab). Everything prints from Spark's own optimizer."""
import os
from pyspark.sql import SparkSession, functions as F

DATA = os.environ.get("PYSPARK101_DATA", os.path.join(os.path.dirname(__file__), "..", "out"))
spark = (SparkSession.builder.master("local[4]").appName("ch14-catalyst")
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
RuleExecutor = jvm.org.apache.spark.sql.catalyst.rules.RuleExecutor

orders = (spark.read.csv(os.path.join(DATA, "orders.csv"), header=True).withColumn("amount", F.col("amount").try_cast("double"))
          .withColumn("customer_id", F.col("customer_id").try_cast("long")))
cust = spark.read.parquet(os.path.join(DATA, "customers.parquet")).dropDuplicates(["customer_id"])

def phase(df, name):
    qe = df._jdf.queryExecution()
    return {"parsed": qe.logical(), "analyzed": qe.analyzed(), "optimized": qe.optimizedPlan(), "physical": qe.executedPlan()}[name].treeString()

q = (orders.where("amount > 100 + 100").where("status = 'shipped'").select("order_id", "city", "amount").where("amount < 1000"))

print("== 1. the four plans for one query (each is a tree)")
for p in ("parsed", "analyzed", "optimized", "physical"):
    print(f"--- {p}\n{phase(q, p)}")

print("== 1b. analysis fails before any data is read (a typo in a column name)")
try:
    orders.select("amout")
except Exception as e:
    print("  error class:", getattr(e, "getCondition", lambda: None)() or type(e).__name__)

print("== 2. which rules changed the plan (effective runs only)")
RuleExecutor.resetMetrics()
q2 = orders.where("amount > 100 + 100").where("status = 'shipped'").select("order_id", "city", "amount").where("amount < 1000")
q2.explain()                      # forces analysis and optimization
import re
dump = str(RuleExecutor.dumpTimeSpent())
total = re.search(r"Total number of runs: (\d+)", dump).group(1)
changed = [(int(m.group(2)), int(m.group(3)), m.group(1).split(".")[-1])
           for m in re.finditer(r"^(\S+)\s+\d+ / \d+\s+(\d+) / (\d+)", dump, re.M) if int(m.group(2)) > 0]
print(f"  rules ran {total} times in total, and these {len(changed)} actually changed the plan:")
for eff, runs, name in sorted(changed, reverse=True):
    print(f"  {name:<40} changed it {eff} of {runs} runs")

print("== 3. turn two rules off and look again")
pre = "org.apache.spark.sql.catalyst.optimizer."
spark.conf.set("spark.sql.optimizer.excludedRules", pre + "ConstantFolding," + pre + "PushDownPredicates")
q3 = orders.where("amount > 100 + 100").where("status = 'shipped'").select("order_id", "city", "amount")
print(phase(q3, "optimized")); q3.explain()
spark.conf.unset("spark.sql.optimizer.excludedRules")

print("== 4. inferred filters: a join key can never be NULL after an inner join")
j = orders.join(cust, "customer_id")
print(phase(j, "optimized"))

print("== 5. a Python UDF blocks it (Catalyst cannot look inside)")
@F.udf("boolean")
def big(a): return a is not None and a > 200
print(phase(orders.where(big("amount")), "optimized"))

print("== 6. whole-stage code generation: the Java Spark writes for a stage")
import io, contextlib
spark.conf.set("spark.sql.adaptive.enabled", "false")   # adaptive plans print their code only after they run
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    orders.where("amount > 200").groupBy("city").agg(F.sum("amount")).explain("codegen")
txt = buf.getvalue()
print(f"  explain('codegen') printed {len(txt.splitlines())} lines; the first Java lines:")
i = txt.find("final class")
print("\n".join(txt[i:].splitlines()[:12]))
spark.conf.set("spark.sql.adaptive.enabled", "true")

print("== 6b. adaptive execution: the plan before and after it runs")
agg2 = orders.groupBy("city").count()
agg2.explain()
agg2.collect()
agg2.explain()

print("== 7. statistics and the cost view")
spark.sql("DROP TABLE IF EXISTS demo_orders_stats")
orders.limit(5000).write.mode("overwrite").saveAsTable("demo_orders_stats")
spark.sql("ANALYZE TABLE demo_orders_stats COMPUTE STATISTICS")
spark.conf.set("spark.sql.cbo.enabled", "true")   # off by default; it makes explain show row counts
spark.table("demo_orders_stats").where("amount > 100").explain("cost")
spark.sql("DROP TABLE demo_orders_stats")
spark.stop()
