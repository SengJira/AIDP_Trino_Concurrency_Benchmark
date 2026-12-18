| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) | Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |
|---|---|---|---|---|---|---|---|---|---|---|
| Q2048_350t_20261201_050753 | 350 | 350 | 0 | 350 (100%) | 4,951 | - / - / - | 4,908 | 0.0 | 0 | 0.00 |

**Q2048_350t_20261201_050753 errors**
- 277 x `The operation lasted too long: It took N,N,N milliseconds, but should not have lasted longer than N,N,N milliseconds.`
- 73 x `java.sql.SQLException: Query failed (#QUERY): Query killed because the cluster is out of memory. Please try again in a few minutes.`
