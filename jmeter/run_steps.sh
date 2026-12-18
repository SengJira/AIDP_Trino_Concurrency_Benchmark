#!/usr/bin/env bash
# Stepped concurrency runner for trino_benchmark.jmx (Linux / macOS).
#
#   JMETER_HOME=/opt/apache-jmeter-5.6.3 ./run_steps.sh \
#     --url "jdbc:trino://trino.lab:443/iceberg?SSL=true" --user bench \
#     --csv ../queries_360.csv --threads "50 100 200 350" \
#     [--session "iterative_optimizer_timeout:10m;join_distribution_type:BROADCAST"] \
#     [--ramp 1] [--sla-ms 3600000] [--cooldown 300] [--tag baseline]
#
# The password is read once (or from $TRINO_PASSWORD) and only written to a temporary
# -q properties file (mode 600) that is removed after each run.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
url=""; user=""; csv=""; threads="50 100 200 350"; ramp=1; session=""; sla=3600000; qto=0; cool=300; tag=run
out="$here/results"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --url) url="$2"; shift 2;;   --user) user="$2"; shift 2;;   --csv) csv="$2"; shift 2;;
    --threads) threads="$2"; shift 2;;   --ramp) ramp="$2"; shift 2;;   --session) session="$2"; shift 2;;
    --sla-ms) sla="$2"; shift 2;;   --query-timeout-s) qto="$2"; shift 2;;   --cooldown) cool="$2"; shift 2;;
    --tag) tag="$2"; shift 2;;   --out) out="$2"; shift 2;;
    *) echo "unknown option $1"; exit 1;;
  esac
done
[[ -n "$url" && -n "$user" && -n "$csv" ]] || { echo "need --url --user --csv"; exit 1; }
jm="${JMETER_HOME:?set JMETER_HOME}/bin/jmeter"
ls "$JMETER_HOME"/lib/trino-jdbc-*.jar >/dev/null 2>&1 || echo "WARNING: trino-jdbc-*.jar not in $JMETER_HOME/lib"
csv="$(cd "$(dirname "$csv")" && pwd)/$(basename "$csv")"
rows=$(( $(wc -l < "$csv") - 1 ))
for t in $threads; do if (( t > rows )); then echo "WARNING: $t threads but only $rows queries in CSV"; fi; done
if [[ -n "$session" ]]; then if [[ "$url" == *\?* ]]; then url="$url&sessionProperties=$session"; else url="$url?sessionProperties=$session"; fi; fi
pw="${TRINO_PASSWORD:-}"
[[ -n "$pw" ]] || { read -r -s -p "Trino password for $user (Enter for none): " pw; echo; }
esc() { printf '%s' "$1" | sed 's/\\/\\\\/g'; }

mkdir -p "$out"; set -- $threads; total=$#; i=0
for t in $threads; do
  i=$((i+1)); run="$out/${tag}_${t}t_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$run"
  props="$(mktemp)"; chmod 600 "$props"
  cat > "$props" <<EOF
db_url=$(esc "$url")
db_user=$(esc "$user")
db_pass=$(esc "$pw")
csv=$(esc "$csv")
threads=$t
ramp=$ramp
sla_ms=$sla
query_timeout_s=$qto
sample_variables=tier,gib,hours
jmeter.save.saveservice.output_format=csv
jmeter.save.saveservice.connect_time=true
jmeter.save.saveservice.thread_counts=true
jmeter.save.saveservice.response_message=true
jmeter.save.saveservice.assertion_results_failure_message=true
EOF
  since="$(date +%Y-%m-%dT%H:%M:%S%:z)"
  echo; echo "=== [$i/$total] $t threads, ramp ${ramp}s, session='$session' -> $run (since $since)"
  "$jm" -n -t "$here/trino_benchmark.jmx" -q "$props" -l "$run/results.jtl" -j "$run/jmeter.log" -e -o "$run/report" || true
  rm -f "$props"
  printf 'threads=%s\nramp=%s\nsession=%s\nsince=%s\nuntil=%s\n' "$t" "$ramp" "$session" "$since" "$(date +%Y-%m-%dT%H:%M:%S%:z)" > "$run/run_info.txt"
  echo "Collect Trino stats now: python3 $here/../tools/collect_trino_stats.py --host <coordinator> --user $user --ask-password --since $since -o $run/trino_stats.csv --details"
  if (( i < total )); then echo "cooldown ${cool}s"; sleep "$cool"; fi
done
echo; echo "Compare runs: python3 $here/../tools/analyze_jtl.py $out/${tag}_*/results.jtl"
