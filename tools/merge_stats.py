#!/usr/bin/env python3
"""Merge trino_stats CSV snapshots of one run, de-duplicated by query_id.

Later files win, so the final snapshot (taken after the run) gives each query its last state;
earlier snapshots keep queries that had already expired from query history.
"""
import argparse, csv, sys

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("inputs", nargs="+", help="snapshot CSVs, oldest first (missing files are skipped)")
p.add_argument("-o", "--output", required=True)
a = p.parse_args()
merged, keys = {}, []
for path in a.inputs:
    try:
        with open(path, newline="") as fh:
            for r in csv.DictReader(fh):
                keys += [k for k in r if k not in keys]
                merged[r["query_id"]] = r
    except FileNotFoundError:
        continue
if not merged:
    sys.exit("no rows in any snapshot")
rows = sorted(merged.values(), key=lambda r: r["created"])
with open(a.output, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=keys)
    w.writeheader()
    w.writerows(rows)
states = {}
for r in rows:
    states[r["state"]] = states.get(r["state"], 0) + 1
print(f"merged {len(rows)} queries from {len(a.inputs)} snapshots -> {a.output}: {states}")
