#!/usr/bin/env bash
# B24: customer-size queries (24 GiB, 12 hourly partitions), 100 threads, 4 h SLA, cap of 20 set in Starburst workload management.
# Usage: runs/phase6/chain_b24.sh <tag> [session properties]
set -euo pipefail
cd "$(dirname "$0")/../.."
tag="${1:?usage: chain_b24.sh <tag> [session]}"; session="${2:-}"
tools/run_scenario.sh "$tag" --threads 100 --csv queries_24g.csv --sla-ms 14400000 --role sysadmin \
  --client-tags bench --sample-s 30 --stats-every 600 ${session:+--session "$session"}
