| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| F1_350t_20261201_001904 | 350 | 350 | 1 | 349 (100%) | 31 | 31 / 31 / 31 | 19 | 0.0 | 6 | 0.19 |

**F1_350t_20261201_001904 errors**
- 349 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
