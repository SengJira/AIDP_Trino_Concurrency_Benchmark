#!/usr/bin/env bash
# Wait for B24_bcast to finish, cool down 300 s, then a 30-thread smoke run to confirm the cap of 20 (10 s sampling).
set -euo pipefail
cd "$(dirname "$0")/../.."
while pgrep -f 'chain_b24.sh B24_bcast' >/dev/null; do sleep 30; done
sleep 300
tools/run_scenario.sh B24_capcheck --threads 30 --csv queries_smoke.csv --role sysadmin --client-tags bench --sample-s 10
