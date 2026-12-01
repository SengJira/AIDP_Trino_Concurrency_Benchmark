| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| F4_150t_20261201_001127 | 150 | 150 | 16 | 134 (89%) | 140 | 139 / 140 / 140 | 10 | 0.0 | 96 | 0.69 |

**F4_150t_20261201_001127 errors**
- 134 x `java.sql.SQLException: Query failed (#QUERY): Max requests queued per destination N exceeded for HttpDestination[oejc.Origin@bNcNaN[URL`
