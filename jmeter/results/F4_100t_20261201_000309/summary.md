| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| F4_100t_20261201_000309 | 100 | 100 | 46 | 54 (54%) | 376 | 373 / 375 / 376 | 7 | 0.0 | 276 | 0.73 |

**F4_100t_20261201_000309 errors**
- 54 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
