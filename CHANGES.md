# Changes to the original kit

Small fixes only; the benchmark query (`tools/query_template.sql`) is unchanged.

| File | Change | Why |
|---|---|---|
| `tools/generate_data.py`, `sql/setup_reference_iceberg.sql` | `"timestamp"` column: cast the hour epoch to `bigint` before `* 1000` | Trino evaluated `(hour_epoch + random(3600)) * 1000` as `integer` and failed with `NUMERIC_VALUE_OUT_OF_RANGE: integer multiplication overflow` for 2027 dates |

## Added files

| File | Purpose |
|---|---|
| `.env.example` | Variable names for the lab credentials (values live outside the repo, e.g. `~/.aidp_bench.env`, mode 600) |
| `.gitignore` | Keeps raw `.jtl`, HTML reports, `jmeter.log`, local tools and env files out of git |
| `scripts/check_secrets.sh` | Fails if any credential value from the environment appears in tracked or staged files |
| `tools/phase0_discovery.py` | Read-only discovery queries (nodes, catalogs, schema locations) |
