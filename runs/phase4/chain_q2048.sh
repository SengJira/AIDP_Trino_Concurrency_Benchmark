#!/usr/bin/env bash
# Rerun after the cluster change max-requests-queued-per-destination 1024 -> 2048 (exchange + scheduler http clients).
cd "$(dirname "$0")/../.."
tools/run_scenario.sh Q2048 --threads "100 150 200 350" --role sysadmin --cooldown 300
