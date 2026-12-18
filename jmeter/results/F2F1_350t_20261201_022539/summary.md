| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| F2F1_350t_20261201_022539 | 350 | 350 | 2 | 348 (99%) | 44 | 43 / 43 / 43 | 15 | 0.0 | 12 | 0.27 |

**F2F1_350t_20261201_022539 errors**
- 348 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
