# Trino / Starburst concurrency benchmark kit

This kit replays the customer's `light_200` / `light_350` JMeter test on your own Starburst / Trino cluster.

The customer query is used unchanged: one fact table, 5 LEFT JOINs to lookup tables, a GROUP BY and a `RANK()` window, plus ~170 `count(col)` that force nearly every column to be read. The tables are rebuilt with the same names and columns, filled with synthetic data generated inside Trino.

## What's inside

| Path | Purpose |
|---|---|
| `tools/generate_data.py` | Creates the schema, the 5 lookup tables and `b_detail_ufdr_other_1` (174 columns, partitioned year/month/day/hour), then fills one hourly partition per INSERT. Includes a calibration mode. |
| `tools/make_queries.py` | Writes the query CSV (`tier\|gib\|days\|hours\|sql`) in the same format as the customer's `queries_light_360.csv`: ~24 GiB per query, no partition read twice, queries crossing midnight get two date groups. |
| `tools/query_template.sql` | The customer query text, with table names and the WHERE clause as placeholders. |
| `jmeter/trino_benchmark.jmx` | Cleaned copy of the customer plan. Every setting is a `-J` property, there is no password in the file, and no listener writes stray files. |
| `jmeter/run_steps.ps1` / `run_steps.sh` | Run a series of concurrency steps (e.g. 50, 100, 200, 350). Each step gets its own folder with `results.jtl`, the HTML report and `jmeter.log`. |
| `tools/analyze_jtl.py` | Compares runs in one table: passed/failed, run time, percentiles, connect time, GiB/s, grouped errors. |
| `tools/collect_trino_stats.py` | Pulls Trino's own per-query timings (queued, analysis, planning, execution, plus CPU and input bytes with `--details`). This shows **where** the time went. |
| `trino/` | Sample resource-group config and coordinator settings. |
| `sql/` | Reference DDL/INSERT and 3 sample queries, for review. |

## Prerequisites

- **Starburst / Trino** with a catalog on your object store (Iceberg or Hive, e.g. on ObjectScale S3 or PowerScale S3/HDFS) where you can create a schema.
- **Optional:** a `tpch` catalog. It is only used as a parallel row source for data generation. Without it, use `--row-source unnest`, which works anywhere but generates data on a single worker.
- **Python 3.9+:** `pip install -r tools/requirements.txt`
- **JMeter 5.6.3** with the Trino JDBC driver (`io.trino:trino-jdbc` from Maven Central, matching your server version) copied into `JMETER_HOME/lib`.

## Step 1: Size the dataset

Customer reference: about **8 GiB per hour partition**, 61 days (2027-06-01 to 07-31), **~24 GiB per query** (usually 3 hours). A 350-query run scans **8.4 TiB** and a 200-query run **4.8 TiB**.

| Profile | GiB/hour | Days | Stored | Per query (`--target-gib`) | Notes |
|---|---|---|---|---|---|
| Full replica | 8 | 61 | ~11.4 TiB | 24 | Same scan volume as the customer |
| Reduced | 2 | 61 | ~2.9 TiB | 6 | Same partitions per query and planning load, ¼ of the scan |
| Smoke test | 0.5 | 3 | ~36 GiB | 1.5 | Checks the setup only; use `--wrap` for 350 queries |

## Step 2: Calibrate and load data

```bash
cd tools
# 1. load ONE hour and measure the bytes per row on your storage / format
python generate_data.py --host trino.lab --port 443 --user bench --ask-password \
    --catalog iceberg --schema benchmark --location s3://bench/benchmark \
    --hours 1 --rows-per-hour 2000000 --calibrate --target-gib-per-hour 8
#   -> prints "For 8 GiB/hour use --rows-per-hour N"

# 2. load the range (hours already present are skipped, so it is safe to re-run)
#    start with a fresh schema, or note that the calibration hour stays at its smaller size
python generate_data.py ... --start 2027-06-01 --days 61 --rows-per-hour N --parallel 4
```

- Use `--connector hive` for a Hive catalog and `--format ORC` to match an ORC source.
- `--print-sql` only prints the SQL, without connecting.
- Decide deliberately whether to collect statistics (`--analyze` or `--analyze-only`). It changes how the join step that timed out at the customer (`DetermineJoinDistributionType`) behaves. Test both ways (see the matrix below).

## Step 3: Build the query file

```bash
python make_queries.py --from-trino --host trino.lab --user bench --ask-password \
    --catalog iceberg --schema benchmark --count 360 --target-gib 24 -o ../queries_360.csv
```

`--from-trino` reads the real partition sizes. Offline alternative: `--gib-per-hour 8 --start 2027-06-01 --days 61`.

## Step 4: Run JMeter

Windows:
```powershell
cd jmeter
.\run_steps.ps1 -JMeterHome C:\jmeter\apache-jmeter-5.6.3 `
   -DbUrl "jdbc:trino://trino.lab:443/iceberg?SSL=true&SSLVerification=NONE" -DbUser bench `
   -Csv ..\queries_360.csv -Threads 350 -Tag R1_customer_350
```

Linux:
```bash
JMETER_HOME=/opt/apache-jmeter-5.6.3 ./run_steps.sh --url "jdbc:trino://trino.lab:443/iceberg?SSL=true" \
   --user bench --csv ../queries_360.csv --threads "350" --tag R1_customer_350
```

- **Session settings** go in the JDBC URL through `-SessionProperties` / `--session`, e.g. `"iterative_optimizer_timeout:10m;join_distribution_type:BROADCAST"`. This replaces the customer's `initQuery SET SESSION`, which added 15–25 s of connect time per query because each `SET SESSION` waited in the cluster queue.
- `-Ramp` / `--ramp` controls the burst. The customer used 1 s.
- `-SlaMs` sets when a query counts as failed (default 1 h).

## Step 5: Collect Trino stats immediately after each step

`system.runtime.queries` keeps only recent queries: `query.max-history` defaults to 100. Set the values in `trino/coordinator-config-additions.properties` before testing, then run:

```bash
python tools/collect_trino_stats.py --host trino.lab --user bench --ask-password \
   --since <since time printed by the runner> -o jmeter/results/<run>/trino_stats.csv --details
```

## Step 6: Compare runs

```bash
python tools/analyze_jtl.py jmeter/results/*/results.jtl --md summary.md
```

## Test matrix

**A. Reproduce the customer behaviour** (default coordinator settings, no resource-group cap):

| Run | Threads | Session properties | Customer result |
|---|---|---|---|
| R1 | 350 | *(none)* | report19: 100% failed, optimizer timeout (3 min default) in `DetermineJoinDistributionType` |
| R2 | 350 | `iterative_optimizer_timeout:10m` | report20: 94% failed at ~5 min, worker task-status "Idle timeout 15000 ms" |
| R3 | 200 | `iterative_optimizer_timeout:10m` | report24: 0% failed, but 906–1,737 s per query, ~2.75 GiB/s total |

**B. Remediation** (run each against R2/R3):

| Run | Change | Expected effect |
|---|---|---|
| F1 | `join_distribution_type:BROADCAST` (lookup tables are small) | Removes the cost-based join decision that timed out |
| F2 | `ANALYZE` all tables (and run with and without F1) | Statistics are ready instead of fetched at planning time |
| F3 | Resource groups: `trino/resource-groups.json` with `hardConcurrencyLimit` 20/40/60 | Queries queue instead of overloading the workers; much lower per-query time, similar or better total time, no collapse at 350 |
| F4 | Steps `50,100,200,350` with the best of F1–F3, `-CooldownSec 300` | Shows where total throughput (GiB/s) stops rising: the real capacity |

## What to watch during runs

- **Coordinator:** CPU and heap during the first minutes (planning storm), metastore / catalog latency.
- **Workers:** CPU, heap, GC pauses, network. Task-status timeouts appear when workers stall.
- **Storage:** read throughput and latency on the ObjectScale / PowerScale side. Compare it with the GiB/s from `analyze_jtl.py` and `collect_trino_stats.py --details` to see whether storage or compute is the limit.
- **Caching:** turn off or note any read cache (e.g. Starburst Warp Speed / filesystem cache). The test is designed so every partition is read cold, once.

## Caveats

- The data is synthetic. Value distributions, string lengths and compression differ from the real data, so calibrate GiB/hour on your storage. Absolute times won't match the customer's; the failure modes and the scaling shape are what should carry over.
- Results scale with cluster size. The customer errors show at least 6 workers. If your lab differs, scale the thread counts by worker count when comparing.
- Lookup table sizes (30 protocol categories, 300 protocol types, 10k applications, 200 app groups, 100k devices) are assumptions. Adjust them at the top of `generate_data.py` if you know the real ones.
