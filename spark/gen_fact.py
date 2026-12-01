"""Spark job: generate b_detail_ufdr_other_1 rows as Parquet on ObjectScale.

Rendered by tools/spark_load.py, which replaces __COLUMNS__ with the column list
translated from tools/generate_data.py (same names, types and value distributions).
Each Spark task writes exactly one file into one hour, so every file has a single
(year, month, day, hour) value and pyiceberg add_files can infer its partition.

Confs (spark.bench.*): out, start (YYYY-MM-DD), first.hour, hours, rows.per.hour,
files.per.hour, hours.per.chunk
"""
import re
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

COLUMNS = __COLUMNS__  # [(name, spark_type, spark_sql_expr using hour_epoch)]

spark = SparkSession.builder.getOrCreate()
conf = spark.conf
out = conf.get("spark.bench.out").rstrip("/")
start = conf.get("spark.bench.start")
first = int(conf.get("spark.bench.first.hour", "0"))
hours = int(conf.get("spark.bench.hours"))
rows = int(conf.get("spark.bench.rows.per.hour"))
files = int(conf.get("spark.bench.files.per.hour", "12"))
chunk = int(conf.get("spark.bench.hours.per.chunk", "24"))
if rows % files:
    raise SystemExit(f"rows.per.hour ({rows}) must be a multiple of files.per.hour ({files})")
spark.conf.set("spark.sql.session.timeZone", "UTC")
base = int(datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())

select = [f"cast({e} AS {t}) AS {n}" for n, t, e in COLUMNS]
select += [f"cast({p}(timestamp_seconds(hour_epoch)) AS int) AS {p}" for p in ("year", "month", "day", "hour")]
fs = spark._jvm.org.apache.hadoop.fs
hconf = spark._jsc.hadoopConfiguration()

# Remove earlier chunks that overlap this load's hours, so the register step never sees an hour twice.
# Chunk dirs are named h<first>-<last>; legacy h<first> dirs are treated as one chunk long.
root = fs.Path(out)
rfs = root.getFileSystem(hconf)
if rfs.exists(root):
    for st in rfs.listStatus(root):
        m = re.fullmatch(r"h(\d+)(?:-(\d+))?", st.getPath().getName())
        if m:
            lo = int(m.group(1))
            hi = int(m.group(2)) if m.group(2) else lo + chunk - 1
            if lo < first + hours and hi >= first:
                rfs.delete(st.getPath(), True)

t_all = time.time()
for h0 in range(first, first + hours, chunk):
    n = min(chunk, first + hours - h0)
    path = f"{out}/h{h0:05d}-{h0 + n - 1:05d}"
    t0 = time.time()
    # range() splits ids evenly, so with rows % files == 0 each task covers one hour only
    df = spark.range(0, n * rows, numPartitions=n * files)
    df = df.withColumn("hour_epoch", F.lit(base + h0 * 3600).cast("bigint") + F.floor(F.col("id") / rows) * 3600)
    df = df.selectExpr(*select)
    for c in ("year", "month", "day", "hour"):
        df = df.withColumn(f"p_{c}", F.col(c))
    df.write.mode("overwrite").partitionBy("p_year", "p_month", "p_day", "p_hour").parquet(path)
    print(f"[bench] hours {h0}..{h0 + n - 1} ({n * rows:,} rows) written in {time.time() - t0:,.0f}s -> {path}", flush=True)
print(f"[bench] done: {hours} hours in {time.time() - t_all:,.0f}s", flush=True)
spark.stop()
