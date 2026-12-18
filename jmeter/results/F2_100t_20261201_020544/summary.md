| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| F2_100t_20261201_020544 | 100 | 100 | 58 | 42 (42%) | 543 | 541 / 542 / 543 | 7 | 0.0 | 348 | 0.64 |

**F2_100t_20261201_020544 errors**
- 42 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
