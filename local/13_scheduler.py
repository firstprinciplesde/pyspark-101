"""Chapter 13: executors, jobs, stages and tasks, read from Spark's own status API.
Runs on a local cluster with two real executor processes (works on a laptop or in Colab).
The same numbers are in the Spark UI at http://localhost:4040 while it runs."""
import os, json, urllib.request
from pyspark.sql import SparkSession, functions as F

DATA = os.environ.get("PYSPARK101_DATA", os.path.join(os.path.dirname(__file__), "..", "out"))
spark = (SparkSession.builder.master("local-cluster[2,1,1024]").appName("ch13-scheduler")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.adaptive.enabled", "false")      # keep 200 shuffle partitions so the task counts are easy to read
         .config("spark.task.maxFailures", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext
API = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
get = lambda path: json.load(urllib.request.urlopen(API + path))

print("== 1. the executors (two worker processes, one core each, plus the driver)")
for e in get("/executors"):
    print(f"  {e['id']:>6}  cores={e['totalCores']}  memory={e['maxMemory']/1024/1024:.0f} MB")

orders = spark.read.csv(os.path.join(DATA, "orders.csv"), header=True).withColumn("amount", F.col("amount").try_cast("double"))
print("== 2. one action, traced: filter, count per city, collect")
before = {j["jobId"] for j in get("/jobs")}
rows = orders.where("amount > 100").groupBy("city").count().collect()
for j in sorted(get("/jobs"), key=lambda j: j["jobId"]):
    if j["jobId"] in before: continue
    print(f"  job {j['jobId']}: {j['name'].split(' at ')[0]}  stages={j['stageIds']}  tasks={j['numTasks']}  skipped tasks={j['numSkippedTasks']}")
    for sid in j["stageIds"]:
        s = get(f"/stages/{sid}")[0]
        print(f"     stage {sid}: {s['status']}  tasks={s['numTasks']}  shuffle write={s['shuffleWriteBytes']} B  shuffle read={s['shuffleReadBytes']} B  | {s['name'].split(' at ')[0]}")

print("== 3. run the same shuffle again: the map stage is skipped, its output is reused")
before = {j["jobId"] for j in get("/jobs")}
agg = orders.where("amount > 100").groupBy("city").count()
agg.collect(); agg.collect()
for j in sorted(get("/jobs"), key=lambda j: j["jobId"]):
    if j["jobId"] in before: continue
    print(f"  job {j['jobId']}: stages={j['stageIds']}  tasks run={j['numTasks'] - j['numSkippedTasks']}  skipped tasks={j['numSkippedTasks']}  skipped stages={j['numSkippedStages']}")

print("== 4. tasks per executor, from the last stage that ran many tasks")
big = max((s for s in get("/stages") if s["status"] == "COMPLETE"), key=lambda s: s["numTasks"])
tasks = get(f"/stages/{big['stageId']}/{big['attemptId']}/taskList?length=1000")
per = {}
for t in tasks: per[t["executorId"]] = per.get(t["executorId"], 0) + 1
print(f"  stage {big['stageId']} had {len(tasks)} tasks, per executor: {dict(sorted(per.items()))}")
print(f"  locality levels used: {sorted({t['taskLocality'] for t in tasks})}")

print("== 5. a task that fails once and is retried (attempt number comes from TaskContext)")
from pyspark import TaskContext
def flaky(it):
    ctx = TaskContext.get()
    if ctx.partitionId() == 0 and ctx.attemptNumber() == 0:
        raise RuntimeError("simulated failure on the first attempt")
    yield sum(1 for _ in it)
out = sc.parallelize(range(1000), 4).mapPartitions(flaky).collect()
print("  result:", out)
last = max(get("/stages"), key=lambda s: s["stageId"])
print(f"  stage {last['stageId']}: tasks={last['numTasks']}  failed task attempts={last['numFailedTasks']}  completed={last['numCompleteTasks']}")
spark.stop()
