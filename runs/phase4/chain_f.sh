#!/usr/bin/env bash
cd "$(dirname "$0")/../.."
tools/run_scenario.sh F4 --threads "25 50 100 150" --role sysadmin --cooldown 120 > runs/phase4/F4.log 2>&1
sleep 300
tools/run_scenario.sh F1 --threads 350 --role sysadmin --session "join_distribution_type:BROADCAST" --cooldown 0 > runs/phase4/F1.log 2>&1
