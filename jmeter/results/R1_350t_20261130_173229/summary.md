| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| R1_350t_20261130_173229 | 350 | 350 | 2 | 348 (99%) | 36 | 36 / 36 / 36 | 19 | 0.0 | 12 | 0.33 |

**R1_350t_20261130_173229 errors**
- 348 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
