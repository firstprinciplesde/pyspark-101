"""The 14 interview coding problems (C1 to C14), each solved and checked on a tiny input."""
from pyspark.sql import functions as F, Window as W

def rows(df, *cols):
    return [tuple(r) for r in df.select(*cols).collect()]

def emp(spark):
    return spark.createDataFrame([("a", "x", 10), ("a", "y", 30), ("a", "z", 20), ("b", "p", 5)], "dept STRING, name STRING, sal INT")

def test_c1_top_n(spark):
    w = W.partitionBy("dept").orderBy(F.desc("sal"))
    got = emp(spark).withColumn("rn", F.row_number().over(w)).where("rn <= 2")
    assert sorted(rows(got, "dept", "name")) == [("a", "y"), ("a", "z"), ("b", "p")]

def test_c2_keep_latest(spark):
    df = spark.createDataFrame([(1, "2025-01-01", 1, "old"), (1, "2025-03-01", 2, "new")], "id INT, d STRING, seq INT, v STRING")
    w = W.partitionBy("id").orderBy(F.desc("d"), F.desc("seq"))
    assert rows(df.withColumn("rn", F.row_number().over(w)).where("rn = 1"), "v") == [("new",)]

def test_c3_running_total(spark):
    df = spark.createDataFrame([("a", 1, 5), ("a", 2, 5), ("a", 3, 5)], "k STRING, d INT, x INT")
    w = W.partitionBy("k").orderBy("d").rowsBetween(W.unboundedPreceding, W.currentRow)
    assert [r[0] for r in rows(df.withColumn("t", F.sum("x").over(w)).orderBy("d"), "t")] == [5, 10, 15]

def test_c4_second_highest(spark):
    w = W.partitionBy("dept").orderBy(F.desc("sal"))
    got = emp(spark).withColumn("r", F.dense_rank().over(w)).where("r = 2")
    assert rows(got, "dept", "name") == [("a", "z")]

def test_c5_explode_collect(spark):
    df = spark.createDataFrame([(1, ["a", "b"]), (2, ["a"])], "id INT, tags ARRAY<STRING>")
    got = df.select("id", F.explode("tags").alias("tag")).groupBy("tag").agg(F.sort_array(F.collect_list("id")).alias("ids"))
    assert sorted((r["tag"], r["ids"]) for r in got.collect()) == [("a", [1, 2]), ("b", [1])]

def test_c6_pivot(spark):
    df = spark.createDataFrame([("t", "open", 1), ("t", "done", 2)], "c STRING, s STRING, n INT")
    got = df.groupBy("c").pivot("s", ["open", "done"]).sum("n")
    assert rows(got, "c", "open", "done") == [("t", 1, 2)]

def test_c7_null_counts(spark):
    df = spark.createDataFrame([(1, None), (None, None)], "a INT, b STRING")
    got = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])
    assert rows(got, "a", "b") == [(1, 2)]

def test_c8_anti_join(spark):
    a = spark.createDataFrame([(1,), (2,), (3,)], "id INT")
    b = spark.createDataFrame([(2,)], "id INT")
    assert sorted(rows(a.join(b, "id", "left_anti"), "id")) == [(1,), (3,)]

def test_c9_sessionize(spark):
    df = spark.createDataFrame([("u", 0), ("u", 100), ("u", 3000), ("u", 3100)], "user STRING, ts INT")
    w = W.partitionBy("user").orderBy("ts")
    new = F.when(F.col("ts") - F.lag("ts").over(w) > 1800, 1).otherwise(0)
    got = df.withColumn("new", new).withColumn("session", F.sum("new").over(w.rowsBetween(W.unboundedPreceding, 0)))
    assert [r[0] for r in rows(got.orderBy("ts"), "session")] == [0, 0, 1, 1]

def test_c10_word_count(spark):
    df = spark.createDataFrame([("a b a",), ("b",)], "line STRING")
    got = df.select(F.explode(F.split("line", r"\s+")).alias("w")).groupBy("w").count()
    assert sorted(rows(got, "w", "count")) == [("a", 2), ("b", 2)]

def test_c11_flatten(spark):
    df = spark.createDataFrame([(1, ("ana",), [("s1", 2), ("s2", 1)])], "id INT, user STRUCT<name: STRING>, items ARRAY<STRUCT<sku: STRING, qty: INT>>")
    got = df.select("id", "user.name", F.explode("items").alias("it")).select("id", "name", "it.sku", "it.qty")
    assert sorted(rows(got, "name", "sku", "qty")) == [("ana", "s1", 2), ("ana", "s2", 1)]

def test_c12_rolling_7_days(spark):
    df = spark.createDataFrame([("2025-01-01", 10), ("2025-01-05", 20), ("2025-01-10", 30)], "d STRING, x INT")
    df = df.withColumn("day", F.datediff(F.to_date("d"), F.lit("1970-01-01")))
    w = W.orderBy("day").rangeBetween(-6, 0)
    assert [r[0] for r in rows(df.withColumn("avg", F.avg("x").over(w)).orderBy("day"), "avg")] == [10.0, 15.0, 25.0]

def test_c13_gaps_and_islands(spark):
    df = spark.createDataFrame([(1,), (2,), (3,), (7,), (8,), (10,)], "day INT")
    got = (df.withColumn("g", F.col("day") - F.row_number().over(W.orderBy("day")))
             .groupBy("g").agg(F.min("day").alias("start"), F.max("day").alias("end")))
    assert sorted(rows(got, "start", "end")) == [(1, 3), (7, 8), (10, 10)]

def test_c14_salted_join(spark):
    n = 4
    big = spark.createDataFrame([(1, i) for i in range(20)] + [(2, 99)], "k INT, v INT")
    small = spark.createDataFrame([(1, "a"), (2, "b")], "k INT, name STRING")
    b = big.withColumn("salt", (F.rand(seed=1) * n).cast("int"))
    s = small.crossJoin(spark.range(n).select(F.col("id").cast("int").alias("salt")))
    assert b.join(s, ["k", "salt"]).count() == big.join(small, "k").count() == 21
