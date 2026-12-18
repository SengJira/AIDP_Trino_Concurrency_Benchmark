#!/usr/bin/env bash
# F2 (statistics collected, run after analyze_f2.sh): one scenario per thread count so
# Trino stats are collected before query history expires (~15 min).
cd "$(dirname "$0")/../.."
grep -q '^analyze finished' runs/phase4/analyze_f2.log || { echo "ANALYZE did not finish"; exit 1; }
tools/run_scenario.sh F2 --threads 100 --role sysadmin --cooldown 0 > runs/phase4/F2_100.log 2>&1
sleep 300
tools/run_scenario.sh F2 --threads 350 --role sysadmin --cooldown 0 > runs/phase4/F2_350.log 2>&1
sleep 300
tools/run_scenario.sh F2F1 --threads 350 --role sysadmin --session "join_distribution_type:BROADCAST" --cooldown 0 > runs/phase4/F2F1_350.log 2>&1
