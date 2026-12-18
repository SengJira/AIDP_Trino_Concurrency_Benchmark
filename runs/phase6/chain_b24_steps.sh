#!/usr/bin/env bash
# B24 at 200 then 350 threads (24 GiB queries, cap of 20 on), 300 s cooldown between runs.
set -euo pipefail
cd "$(dirname "$0")/../.."
for t in 200 350; do
  tools/run_scenario.sh B24_cap20 --threads $t --csv queries_24g_350.csv --sla-ms 14400000 --role sysadmin \
    --client-tags bench --sample-s 30 --stats-every 600
  [[ $t == 350 ]] || sleep 300
done
