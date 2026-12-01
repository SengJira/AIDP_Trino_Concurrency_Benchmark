#!/usr/bin/env bash
# F2 prep: ANALYZE all benchmark tables (kit's generate_data.py --analyze-only).
cd "$(dirname "$0")/../.."
source "${AIDP_ENV:-$HOME/.aidp_bench.env}"
export TRINO_PASSWORD="$DDAE_PASSWORD"
t0=$(date +%s)
.venv/bin/python -W ignore tools/generate_data.py --host ddae.lab9bgp.com --port 443 --user "$DDAE_USER" --insecure \
  --catalog js_financial_ice --schema benchmark_reduced --analyze-only
echo "analyze finished in $(( $(date +%s) - t0 ))s rc=$?"
