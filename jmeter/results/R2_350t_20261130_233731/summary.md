| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| R2_350t_20261130_233731 | 350 | 350 | 1 | 349 (100%) | 25 | 25 / 25 / 25 | 15 | 0.0 | 6 | 0.24 |

**R2_350t_20261130_233731 errors**
- 349 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
