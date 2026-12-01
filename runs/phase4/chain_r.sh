#!/usr/bin/env bash
cd "$(dirname "$0")/../.."
tools/run_scenario.sh R1b --threads 350 --role sysadmin --cooldown 0 > runs/phase4/R1b.log 2>&1
sleep 300
tools/run_scenario.sh R2 --threads 350 --role sysadmin --session "iterative_optimizer_timeout:10m" --cooldown 0 > runs/phase4/R2.log 2>&1
sleep 300
tools/run_scenario.sh R3 --threads 200 --role sysadmin --session "iterative_optimizer_timeout:10m" --cooldown 0 > runs/phase4/R3.log 2>&1
