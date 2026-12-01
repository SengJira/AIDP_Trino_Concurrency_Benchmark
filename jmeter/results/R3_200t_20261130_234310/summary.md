| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| R3_200t_20261130_234310 | 200 | 200 | 9 | 191 (96%) | 80 | 79 / 79 / 80 | 10 | 0.0 | 54 | 0.68 |

**R3_200t_20261130_234310 errors**
- 191 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
