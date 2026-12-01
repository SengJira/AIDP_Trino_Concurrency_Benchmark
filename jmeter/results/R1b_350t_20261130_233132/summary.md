| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| R1b_350t_20261130_233132 | 350 | 350 | 3 | 347 (99%) | 45 | 45 / 45 / 45 | 18 | 0.0 | 18 | 0.40 |

**R1b_350t_20261130_233132 errors**
- 347 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
