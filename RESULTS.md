# AIDP Trino concurrency benchmark – results

Reproduction of the customer's Starburst/Trino concurrency problem (200 concurrent queries pass slowly,
350 fail) on the Dell AIDP lab, using the kit in this repository.

> Status: R1–R3, F1, F2, F4 and the request-queue rerun (Q2048) complete. F3 (resource groups) skipped: the customer's cluster has no resource groups configured.

## Lab under test

| Component | Value |
|---|---|
| Starburst / Trino | 479-e.4, 1 coordinator + **1 worker** (customer: 6+ workers) |
| Catalog | `js_financial_ice` (Iceberg), data in ObjectScale bucket `js-demo` under `perf-bench/` |
| Object storage | Dell ObjectScale, S3 endpoint on the lab network |
| Load generator | JMeter 5.6.3 + trino-jdbc 479 on `aifactory` (384 CPUs, 754 GB RAM) |
| Results store | Elasticsearch / Kibana 9.3.0 (indices `perf-bench-jmeter`, `perf-bench-trino`) |

## Dataset (Reduced profile)

| Item | Value |
|---|---|
| Table | `js_financial_ice.benchmark_reduced.b_detail_ufdr_other_1` (174 columns + year/month/day/hour) |
| Range | 2027-06-01 .. 2027-07-31, 61 days = 1,464 hourly partitions |
| Rows | 9,297,096,864 (6,350,476 per hour) |
| Size | 2.86 TiB, 2.00 GiB per hour, ~339 bytes/row (ZSTD Parquet) |
| Files | 62,236, avg 48 MiB (~42 per hour) |
| Loader | Trino INSERT (`tools/generate_data.py --parallel 4 --row-source tpch`), 15,066 s = 4.2 h, ~0.19 GiB/s |
| Statistics | Trino INSERT writes NDV stats; removed with `ALTER TABLE ... EXECUTE drop_extended_stats` before the baseline (0 of 178 columns with NDV), matching the customer's stats-free table |
| Query set | `queries_360.csv`: 360 copies of the unchanged customer query, each over 3 distinct hourly partitions = 6 GiB |

## Results

### Smoke (3 days, 1.5 GiB per query)

| Threads | Passed | Failed | Wall p50 | Aggregate scan rate |
|---:|---:|---:|---:|---:|
| 5 | 5 | 0 | 18 s | 0.42 GiB/s |
| 20 | 20 | 0 | 61 s | 0.48 GiB/s |
| 50 | 50 | 0 | 135 s | 0.54 GiB/s |

Planning ~0.2 s, no queueing. Wall time grows linearly with threads at a flat ~0.5 GiB/s while Trino reports
~40 busy worker cores: the single worker's CPU is the limit, not ObjectScale.

### Customer scenarios (Reduced, 6 GiB per query)

| Run | Threads | Session | Passed | Failed | Planning p50 / max | Error |
|---|---:|---|---:|---:|---|---|
| R1 | 350 | default | 2 | 348 | 9.2 s / 11.9 s | `REMOTE_TASK_ERROR`: Max requests queued per destination exceeded |
| R1b | 350 | default, `sysadmin` role | 3 | 347 | 9.8 s / 11.0 s | same |
| R2 | 350 | `iterative_optimizer_timeout=10m` | 1 | 349 | 11.5 s / 12.7 s | same |
| R3 | 200 | `iterative_optimizer_timeout=10m` | 9 | 191 | — | same |

- 350 concurrent queries fail on this lab, reproducing the customer's symptom. All failures come within ~10-20 s,
  after planning, when the coordinator dispatches tasks to the worker: one of the coordinator's internal Jetty
  HTTP clients exceeds its per-destination request queue.
- `iterative_optimizer_timeout=10m` does not help: no query hit the optimizer timeout (planning stays ~10 s).
- Planning time rises from 0.2 s (smoke) to ~10 s under 350 concurrent submissions, with no resource-group queueing.
- 200 threads also fail here (the customer's 200 pass slowly). With one worker, all task, status and exchange
  requests go to a single HTTP destination; 6+ workers spread them across 6+ destinations.

### Thread steps (F4, default settings, `sysadmin` role)

| Threads | Passed | Failed | Run time | Passed p50 | Failed p50 | Planning p50 / max | GiB scanned (passed) | GiB/s |
|---:|---:|---:|---:|---:|---:|---|---:|---:|
| 25 | 25 | 0 | 203 s | 201 s | — | n/a (history expired) | 150 | 0.74 |
| 50 | 50 | 0 | 404 s | 401 s | — | 0.7 s / 0.9 s | 300 | 0.74 |
| 100 | 46 | 54 | 376 s | 373 s | 7 s | 2.5 s / 3.0 s | 276 | 0.73 |
| 150 | 16 | 134 | 140 s | 139 s | 10 s | 3.6 s / 4.8 s | 96 | 0.69 |

- The lab's limit is between 50 and 100 concurrent queries. Every failure is the same
  "Max requests queued per destination 1024 exceeded" error, a few seconds after submission.
- Aggregate scan rate is flat at ~0.74 GiB/s from 25 to 150 threads: more concurrency only stretches each query
  (wall time ≈ threads × 6 GiB / 0.74 GiB/s). Total throughput stopped rising before 25 threads.
- Failures start while planning is still short (2.5 s at 100 threads), so on this lab the failure is not a
  planning timeout; it is the coordinator→worker request queue (1024 per destination).

### Broadcast joins (F1, 350 threads, `join_distribution_type=BROADCAST`)

| Run | Passed | Failed | Planning p50 / max | Failed p50 | Error |
|---|---:|---:|---|---:|---|
| F1 | 1 | 349 | 9.2 s / 11.6 s | 19 s | same request-queue error |

Forcing broadcast joins removes the cost-based join-distribution decision but does not change planning time or
the failure; the overflow happens after planning, when tasks are dispatched.

### Collected statistics (F2: `ANALYZE` on all 6 tables)

`ANALYZE` (kit's `generate_data.py --analyze-only`) took 5,784 s (1.6 h) on the one worker; afterwards 178 of 178
fact-table columns have NDV statistics.

| Run | Threads | Session | Passed | Failed | Run time | Planning p50 / max | GiB/s | Compare with |
|---|---:|---|---:|---:|---:|---|---:|---|
| F2 | 100 | default | 58 | 42 | 543 s | 2.2 s / 3.2 s | 0.64 | F4 100: 46 / 54, 2.5 s |
| F2 | 350 | default | 1 | 349 | 28 s | 9.5 s / 10.8 s | — | R1b: 3 / 347, 9.8 s |
| F2+F1 | 350 | `join_distribution_type=BROADCAST` | 2 | 348 | 44 s | 12.0 s / 13.3 s | — | F1: 1 / 349, 9.2 s |

Statistics change little: planning is about the same, 100 threads lets a few more queries through (58 vs 46,
within run-to-run spread), and 350 still fails with the same request-queue error.

### Request-queue limit raised to 2048 (Q2048)

The lab owner changed the cluster config and restarted it (default is 1024):
`exchange.http-client.max-requests-queued-per-destination=2048` and
`scheduler.http-client.max-requests-queued-per-destination=2048`. Same query set, default session, `sysadmin` role;
Trino stats collected right after each step.

| Threads | Completed | Within 1 h SLA | OOM-killed | Run time | Wall p50 (completed) | Planning p50 / max | GiB/s | Same threads at 1024 |
|---:|---:|---:|---:|---:|---:|---|---:|---|
| 100 | 100 | 100 | 0 | 793 s | 782 s | 5.5 s / 7.0 s | 0.76 | F4: 46 / 54 |
| 150 | 150 | 150 | 0 | 1,278 s | 1,262 s | 4.4 s / 5.3 s | 0.70 | F4: 16 / 134 |
| 200 | 200 | 200 | 0 | 1,836 s | 1,808 s | 5.4 s / 6.7 s | 0.65 | R3: 9 / 191 |
| 350 | 274 | 0 | 76 | 4,951 s | 4,921 s | 8.6 s / 9.8 s | 0.33* | R1b: 3 / 347 |

\* completed queries only (274 × 6 GiB / run time); the 76 killed queries also scanned data before being killed.

- The `Max requests queued per destination` error is gone at every thread count. 200 threads now pass slowly
  (~30 min per query), which matches the customer's 200-thread behavior.
- 350 threads hit the next limit, worker memory: 76 queries were killed with
  "Query killed because the cluster is out of memory" (low-memory killer) between ~15 and ~75 min.
  The other 274 completed after ~82 min, so the kit's 1 h duration assertion (`sla_ms=3600000`) marks them failed too.
- Per-query peak user memory stays ~0.55 GiB (p50); the sum of peaks over recorded queries grows from 111 GiB at
  200 threads to 152 GiB at 350 (271 of 350 recorded; early-killed queries had expired from query history).
- Aggregate throughput falls as concurrency rises (0.76 → 0.65 GiB/s from 100 to 200, much lower at 350), so
  the single worker's compute is still the throughput limit.

### Resource-group cap (F3) – skipped: the customer does not use resource groups, so it is out of scope for reproducing their setup.

## Storage vs compute

Raw ObjectScale read throughput was measured outside Trino with `tools/s3_read_test.py`. It does parallel
full-object GETs of random benchmark Parquet files from `aifactory` (400 Gb/s NIC), while Trino ANALYZE was
scanning the same table (`runs/phase5/s3_read_during_analyze.log`):

| Readers | Objects | GiB read | GiB/s |
|---:|---:|---:|---:|
| 16 | 400 | 19.5 | 17.2 |
| 64 | 2,000 | 96.4 | 16.6 |
| 128 | 2,000 | 95.2 | 16.6 |
| 256 | 2,000 | 94.0 | 13.7 |

- ObjectScale serves **~16.6 GiB/s** to a single client, while Trino reads at most **~0.74 GiB/s** on this lab.
  Storage has ~20x headroom over what the Trino worker consumes.
- Trino's scan rate is flat from 25 to 150 threads, and its per-query CPU time shows ~40 busy worker cores.
  The capacity limit is **Trino compute** (one worker), not storage.
- The failure at high concurrency is a third limit, separate from throughput: the coordinator's HTTP request
  queue to each worker (1024 per destination) overflows. With one worker it overflows between 50 and 100
  concurrent queries. Per-worker load falls with more workers, and that would explain why the 6+-worker customer
  cluster passes 200 slowly and fails at 350.
- Remediations that only change planning (`iterative_optimizer_timeout`, broadcast joins, statistics) do not move either limit.
- Raising `max-requests-queued-per-destination` to 2048 (Q2048) removes the queue overflow: 100–200 threads pass,
  slowly. At 350 the next limit is worker memory (low-memory killer) and queries take > 1 h. Passing 350 needs
  more memory and compute per query, i.e. more workers, or a concurrency cap (F3, resource groups) that queues
  the excess instead of running it.

## Method notes and caveats

- **One worker.** Absolute throughput and the thread count at which the request queue overflows scale with the
  worker count; compare shapes, not thresholds, with the customer cluster.
- **Session properties need a role.** `jirawut` cannot set system session properties; R1b–R3 and F-runs use the
  JDBC parameter `roles=system:sysadmin` (per connection, not a cluster change). R1 (no role) and R1b match.
- **JMeter fetches 10 rows** (`resultSetMaxRows=10` in the kit's JMX), so Trino records successful queries as
  `USER_CANCELED`. The aggregation and window complete before the first row is returned.
- **Clock skew.** `aifactory` runs ~42 s ahead of the coordinator; Trino stats windows and Elastic JMeter
  timestamps are shifted by 42.4 s.
- **TLS.** The lab uses a private CA; JDBC uses `SSLVerification=NONE`, Python and curl skip verification.
- **Query history expires after ~15 min.** Stats for multi-step runs must be collected per step; the
  F4 25-thread step's Trino stats had already expired (JMeter data is complete). Later runs use one step per scenario.
- **No worker telemetry.** No `jmx` catalog is exposed; CPU use is derived from Trino's per-query CPU time.
- Generator fix: the kit's `"timestamp"` expression overflowed `integer` for 2027 dates (see `CHANGES.md`).

## Reproduce

```bash
source ~/.aidp_bench.env            # DDAE_USER, DDAE_PASSWORD, DSE_API_KEY (never committed)
tools/run_scenario.sh R1 --threads 350
tools/run_scenario.sh R2 --threads 350 --role sysadmin --session "iterative_optimizer_timeout:10m"
tools/run_scenario.sh F4 --threads 50 --role sysadmin      # one thread count per call (query history ~15 min)
tools/run_scenario.sh F1 --threads 350 --role sysadmin --session "join_distribution_type:BROADCAST"
runs/phase4/analyze_f2.sh && runs/phase4/chain_f2.sh        # F2: ANALYZE, then 100 / 350 / 350+BROADCAST
runs/phase4/chain_q2048.sh                                  # after max-requests-queued-per-destination=2048: 100/150/200/350
python tools/s3_read_test.py --endpoint "$S3_ENDPOINT" --objects 2000 --procs "64 128 256"   # raw ObjectScale GiB/s
.venv/bin/python tools/publish_kibana.py --insecure   # data views + dashboard, exports kibana/*.ndjson
```
