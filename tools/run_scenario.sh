#!/usr/bin/env bash
# One matrix scenario end to end: cluster pre-check -> run_steps.sh -> Trino stats -> JTL summary -> Elastic.
#
#   tools/run_scenario.sh R2 --threads 350 --session "iterative_optimizer_timeout:10m"
#
# Credentials come from $AIDP_ENV (default ~/.aidp_bench.env): DDAE_USER, DDAE_PASSWORD, DSE_API_KEY.
# --role sets a system role on the JDBC connection (needed here to set system session properties).
# --skew-s is the load host's clock minus the coordinator's clock (measured: ~42 s on aifactory).
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck disable=SC1090
source "${AIDP_ENV:-$HOME/.aidp_bench.env}"
export TRINO_PASSWORD="$DDAE_PASSWORD"
py="$root/.venv/bin/python -W ignore"
tag="${1:?usage: run_scenario.sh <tag> --threads \"N ...\" [--session s] [--role r] [--cooldown s] [--force]}"; shift
threads=""; session=""; cool=300; csv="$root/queries_360.csv"; schema=benchmark_reduced; profile=reduced
skew=42.4; force=0; ramp=1; host=ddae.lab9bgp.com; role=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --threads) threads="$2"; shift 2;;  --session) session="$2"; shift 2;;  --cooldown) cool="$2"; shift 2;;
    --csv) csv="$2"; shift 2;;  --schema) schema="$2"; shift 2;;  --profile) profile="$2"; shift 2;;
    --skew-s) skew="$2"; shift 2;;  --ramp) ramp="$2"; shift 2;;  --force) force=1; shift;;  --role) role="$2"; shift 2;;
    *) echo "unknown option $1"; exit 1;;
  esac
done
[[ -n "$threads" ]] || { echo "need --threads"; exit 1; }
max=0; for t in $threads; do (( t > max )) && max=$t; done
if ! $py "$root/tools/precheck_cluster.py" --host "$host" --insecure; then
  if (( max >= 100 && force == 0 )); then echo "Other users have active queries; not starting a ${max}-thread run (use --force)."; exit 2; fi
fi
shift_ts() { $py -c "import datetime as d,sys; print((d.datetime.fromisoformat(sys.argv[1]) - d.timedelta(seconds=float(sys.argv[2]))).isoformat(timespec='seconds'))" "$1" "$2"; }
# One run_steps.sh call per thread count, so each step's Trino stats are collected before query history (~15 min) expires.
i=0; n=$(wc -w <<< "$threads")
for t in $threads; do
  i=$((i + 1))
  mark=$(date +%s)
  JMETER_HOME="${JMETER_HOME:-$root/.tools/apache-jmeter-5.6.3}" "$root/jmeter/run_steps.sh" \
    --url "jdbc:trino://$host:443/js_financial_ice/$schema?SSL=true&SSLVerification=NONE${role:+&roles=system:$role}" --user "$DDAE_USER" \
    --csv "$csv" --threads "$t" --session "$session" --ramp "$ramp" --cooldown 0 --tag "$tag" \
    --out "$root/jmeter/results"
  for d in $(find "$root/jmeter/results" -maxdepth 1 -type d -name "${tag}_${t}t_*" -newermt "@$mark" | sort); do
    since=$(sed -n 's/^since=//p' "$d/run_info.txt"); until=$(sed -n 's/^until=//p' "$d/run_info.txt")
    s=$(shift_ts "$since" "$(echo "$skew + 60" | bc)"); u=$(shift_ts "$until" "$(echo "$skew - 60" | bc)")
    $py "$root/tools/collect_trino_stats.py" --host "$host" --port 443 --https --insecure --user "$DDAE_USER" \
      --since "$s" --until "$u" -o "$d/trino_stats.csv" --details > "$d/trino_stats.log" 2>&1 || echo "stats collection failed, see $d/trino_stats.log"
    $py "$root/tools/analyze_jtl.py" "$d/results.jtl" --md "$d/summary.md" > /dev/null || true
    $py "$root/tools/publish_elastic.py" --profile "$profile" --scenario "$tag" --session "$session" \
      --clock-offset-s "$skew" --insecure "$d"
    echo "== $d"; cat "$d/summary.md" 2>/dev/null | head -30
  done
  if (( i < n )); then echo "cooldown ${cool}s"; sleep "$cool"; fi
done
