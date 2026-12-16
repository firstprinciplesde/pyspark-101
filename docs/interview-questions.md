# 50 most asked PySpark interview questions, with answers
How this list was built: 4 readable guides (DataCamp PySpark, DataCamp Spark, ProjectPro partial, Dataquest partial); 7 other guides failed (403/404/empty). "n of 4" = guides raising the topic. Answers below are corrected against the Spark docs read in rounds 1 to 4; each carries "Shown in chapter". Wrong answers seen in the guides are listed at the end. Coding questions are in the second table, solutions written by us and tested in the demo repo (status column).

| # | n | Question | Answer (short) | Common wrong answer | Ch |
|---|---|---|---|---|---|
| 1 | 4 | Why Spark over pandas or MapReduce? | Distributed, parallel, in-memory pipelines across a cluster; pandas is one machine; MapReduce writes to disk between every step | "Spark is always 100x faster" (a benchmark claim, not a rule) | 1 |
| 2 | 4 | RDD vs DataFrame vs Dataset? | RDD: low-level typed objects, no optimizer. DataFrame: named columns, Catalyst-optimized. Dataset: typed API in Scala/Java only; in Python you only have DataFrames | "Datasets work in Python", "Datasets are faster than DataFrames" | 1, 3 |
| 3 | 4 | Broadcast variables and broadcast joins? | A read-only copy sent once to each executor; a broadcast join ships the small table so the large side is not shuffled; threshold 10 MB by default | Confusing a broadcast variable with a cached DataFrame | 9, 13 |
| 4 | 4 | Join types? | inner, left, right, full outer, left semi, left anti, cross | Forgetting semi and anti | 9 |
| 5 | 4 | cache vs persist? | cache = persist with the default level (DataFrame: memory and disk; RDD: memory only); both lazy, filled on the first action; `unpersist` frees | "cache is in memory only" | 12 |
| 6 | 4 | Spark Streaming? | Today: Structured Streaming, the same DataFrame API on an unbounded table, micro-batches, checkpoints | Describing DStreams as the current API | 16 |
| 7 | 4 | Cluster managers and deploy modes? | Standalone, YARN, Kubernetes (and local); client mode: driver outside the cluster; cluster mode: driver inside | Listing Mesos as current | 13a |
| 8 | 4 | Fault tolerance? | Lineage: a lost partition is recomputed from the steps that built it; checkpoints cut the lineage | "Spark replicates all data" | 11, 13f |
| 9 | 4 | How does Spark connect to Kafka, HDFS, Hive, S3, JDBC? | Built-in readers and connectors; JDBC with partitionColumn and bounds reads in parallel | Old Kafka 0.8 `KafkaUtils.createDirectStream` | 4, 16 |
| 10 | 4 | repartition vs coalesce; how many partitions? | repartition does a full shuffle (up or down); coalesce merges existing partitions without a full shuffle (down only); aim for a few tasks per core and 100-200 MB shuffle partitions | "coalesce can increase partitions" | 13b, 13e |
| 11 | 3 | Lazy evaluation? | Transformations only build a plan; an action runs it | "Spark waits to save memory" | 11 |
| 12 | 3 | Narrow vs wide transformations? | Narrow: each output partition depends on one input partition (filter, select); wide: needs data from many partitions (groupBy, join) so it shuffles | | 11, 13c |
| 13 | 3 | Driver vs executors? | Driver builds the plan and schedules; executors run tasks and hold cached data | | 13a |
| 14 | 3 | What is a DAG? | The graph of operations; split into stages at shuffle boundaries; each stage runs one task per partition | | 13b |
| 15 | 3 | Window functions? | A calculation per row over a partition and order, rows are kept (rank, lag, running total) | A window with no `partitionBy` ("works" but is one task) | 8 |
| 16 | 3 | Catalyst optimizer? | Four phases: analysis, logical optimization, physical planning, code generation | | 13d |
| 17 | 3 | Checkpointing? | Writes data to reliable storage and truncates lineage; different from cache | "same as cache" | 12, 13f |
| 18 | 3 | Data skew and fixes? | One hot key makes one task slow; fixes: AQE skew join, broadcast the small side, salting | Salting with a non-random value, adding an int to a string key | 13e |
| 19 | 3 | Minimizing shuffles? | Filter and project early, broadcast small tables, avoid needless wide operations | | 13c |
| 20 | 3 | Spark vs MapReduce? | In-memory pipelining of chained steps vs disk between stages; richer APIs | | 1 |
| 21 | 3 | map vs flatMap? | map: one output per input; flatMap: zero or more, flattened | | 3 |
| 22 | 3 | reduceByKey vs groupByKey? | reduceByKey combines on the map side first, so it shuffles less | | 13c |
| 23 | 3 | UDF cost? | Python UDFs leave the JVM and are slow; built-ins are optimized; pandas/Arrow UDFs process batches | "UDFs are fine, they are just Python" | 10 |
| 24 | 3 | Creating and reading DataFrames? | `createDataFrame`, `spark.read.format(...)`, tables | | 3, 4 |
| 25 | 3 | Explicit schema? | `StructType`/DDL string avoids the inference pass and wrong types | | 3, 4 |
| 26 | 3 | Transformations vs actions? | Transformations return a new DataFrame lazily; actions (`count`, `show`, `collect`, `write`) start a job | | 11 |
| 27 | 3 | Spark SQL on DataFrames? | Temp view + `spark.sql`; same plan as the DataFrame code | | 10 |
| 28 | 3 | PySpark vs pandas; `toPandas`? | `toPandas` collects everything to the driver, so only for small results | Using it for the full table | 12, 14 |
| 29 | 3 | File formats and pushdown? | Columnar (Parquet, ORC) with compression; filters and columns pushed down to the scan | CSV for everything | 4, 13d |
| 30 | 3 | How do you optimize a slow job? | Read the plan and Spark UI first (skew, spill, shuffle, idle cores), then partitions, joins, caching, formats | Raising memory first | 13 |
| 31 | 3 | Executor sizing? | Set memory and cores per executor and leave headroom for overhead and the OS; defaults 1g and (YARN) 1 core | A formula that ignores overhead | 13a |
| 32 | 2 | Missing data? | Count nulls first, then drop, fill (constants only) or impute | "`fillna` interpolates" | 7 |
| 33 | 2 | Removing duplicates? | `distinct` / `dropDuplicates(subset)`; to keep a specific row use a window and `row_number` | `dropDuplicates` to keep the latest | 6, 19 |
| 34 | 2 | SparkSession vs SparkContext? | SparkSession is the entry point and wraps SparkContext; no SparkContext on Spark Connect | | 3, 13h |
| 35 | 2 | MLlib? | Scalable algorithms and pipelines (pointer, out of scope) | | 1 |
| 36 | 2 | Data security? | Encrypt in transit and at rest, Unity Catalog permissions | | 2 |
| 37 | 2 | Monitoring with the Spark UI? | Jobs, stages, tasks, storage, executors, SQL tabs; port 4040 locally | | 13g |
| 38 | 2 | Out-of-memory errors? | Driver: `collect`, `toPandas`, big broadcast, `maxResultSize`; executor: a task's data or hash table too big, fix with more partitions | "Add more executors" | 13f |
| 39 | 2 | Accumulators? | Tasks add, only the driver reads; inside transformations updates can repeat | Using them for logic in lazy code | 17 |
| 40 | 2 | Word count? | DataFrame: `split`, `explode`, `groupBy().count()` (RDD: flatMap, map, reduceByKey) | | 18 |
| 41 | 2 | Bad-record handling? | Reader `mode` (PERMISSIVE, DROPMALFORMED, FAILFAST) and the corrupt-record column | | 4 |
| 42 | 2 | Reading from a database? | `spark.read.jdbc` with partitionColumn, bounds, numPartitions | | 4 |
| 43 | 2 | Jobs, stages, tasks? | Each action starts a job; stages split at shuffles; one task per partition | | 13b |
| 44 | 1 | Dynamic vs static allocation? | Dynamic adds and removes executors with load; off by default | | 13a |
| 45 | 1 | `transform()` for custom steps? | `df.transform(fn)` chains functions that take and return a DataFrame | | 17 |
| 46 | 1 | Incremental processing? | Process only new data: Delta, watermarks, checkpoints, Auto Loader | | 15, 16 |
| 47 | 1 | Spark Connect? | Thin client sends plans to a server; no RDD API or SparkContext | | 13h |
| 48 | 1 | Speculative execution? | Runs a backup copy of a slow task, keeps the first finisher; off by default | | 13f |
| 49 | 1 | Sparse vs dense vectors? | Sparse stores indices and non-zero values (MLlib, pointer) | | 1 |
| 50 | 1 | GraphX? | Graph API over property graphs (pointer; not in PySpark) | | 1 |

## Wrong or outdated answers in the guides (called out in the video)
Datasets "work in Python" and are "faster than DataFrames"; `fillna()` described as interpolation; salting with `monotonically_increasing_id() % 10` added to a string key; the old Kafka 0.8 DStream code; DStreams presented as the Spark Streaming answer; `cache()` = "memory only" (it is memory and disk for DataFrames); "100 times faster in memory"; the fixed 60/40 memory split; executor sizing that reserves nothing for overhead; `org.apache.spark.metrics` and `SQLTestUtils` offered for PySpark; typo `transfrom`, `applyInPandas` without a schema; window with no `partitionBy` shown as a per-group solution.

## Coding questions (solved live; each is tested in `pyspark-101` before the script quotes it)
| # | Problem | Pattern | Tested |
|---|---|---|---|
| C1 | Top N per group | `row_number()` over `partitionBy(group).orderBy(desc)` then filter | pending |
| C2 | Remove duplicates keeping the latest | window `row_number` with a tiebreaker, not `dropDuplicates` | pending |
| C3 | Running total | `sum().over(partitionBy.orderBy.rowsBetween(unboundedPreceding, currentRow))` | pending |
| C4 | Second highest per group | `dense_rank` = 2 | pending |
| C5 | Explode and re-aggregate | `explode` then `groupBy` + `collect_list` | pending |
| C6 | Pivot | `groupBy().pivot(col, values).agg()` | pending |
| C7 | Null count per column | one `select` with `sum(col.isNull().cast("int"))` per column | pending |
| C8 | Rows missing from another table | `left_anti` join | pending |
| C9 | Sessionize clicks | `lag` for the gap, flag, running `sum` for the session id | pending |
| C10 | Word count | `split`, `explode`, `groupBy().count()` | pending |
| C11 | Flatten nested JSON | struct dot paths and `explode` | pending |
| C12 | Rolling 7-day average | `rangeBetween` on a timestamp in seconds | pending |
| C13 | Gaps and islands | row number difference trick | pending |
| C14 | Join skewed keys | broadcast or salting | pending |
