#!/usr/bin/env python3
"""One summary row per run directory (results.jtl + trino_stats.csv [+ concurrency.csv]).

  python tools/b24_summary.py jmeter/results/B24_* --workers 1 -o results/b24_summary.csv
"""
import argparse, csv, os, sys

csv.field_size_limit(sys.maxsize)


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def col(rows, k):
    return [float(r[k]) for r in rows if r.get(k) not in (None, "")]


def summarise(d, workers):
    jtl = list(csv.DictReader(open(os.path.join(d, "results.jtl"), newline="")))
    ok = [r for r in jtl if r["success"].lower() == "true"]
    span = (max(int(r["timeStamp"]) + int(r["elapsed"]) for r in jtl) - min(int(r["timeStamp"]) for r in jtl)) / 1000
    el = [int(r["elapsed"]) / 1000 for r in jtl]
    gib = sum(float(r["gib"]) for r in ok)
    t = list(csv.DictReader(open(os.path.join(d, "trino_stats.csv"), newline="")))
    rows = sum(col(t, "physical_input_rows")) if t and "physical_input_rows" in t[0] else None
    q = col(t, "queued_s")
    out = dict(run=os.path.basename(d.rstrip("/")), threads=max(int(r["allThreads"]) for r in jtl), queries=len(jtl),
               passed=len(ok), failed=len(jtl) - len(ok), run_time_s=span,
               jmeter_p50_s=pct(el, .5), jmeter_p90_s=pct(el, .9), jmeter_max_s=max(el),
               trino_queries=len(t), queued_share=sum(x > 1 for x in q) / len(q) if q else None,
               trino_queued_p50_s=pct(q, .5), trino_queued_max_s=max(q) if q else None,
               trino_exec_p50_s=pct(col(t, "exec_s"), .5),
               planning_p50_s=pct(col(t, "planning_s"), .5), planning_max_s=max(col(t, "planning_s") or [0]),
               gib_per_query=gib / len(ok) if ok else None, gib_s=gib / span,
               rows_s=rows / span if rows else None, rows_s_per_worker=rows / span / workers if rows else None,
               peak_mem_p50_gib=pct(col(t, "peak_user_mem_gib"), .5), workers=workers)
    c = os.path.join(d, "concurrency.csv")
    if os.path.exists(c):
        s = list(csv.DictReader(open(c, newline="")))
        out["max_running"] = max(int(r["running"]) for r in s)
        out["resource_groups"] = ";".join(sorted({g for r in s for g in r["groups"].split(";") if g}))
    return out


p = argparse.ArgumentParser(description=__doc__)
p.add_argument("dirs", nargs="+")
p.add_argument("--workers", type=int, default=1)
p.add_argument("-o", "--output")
a = p.parse_args()
res = [summarise(d, a.workers) for d in a.dirs]
keys = list(dict.fromkeys(k for r in res for k in r))
w = csv.DictWriter(open(a.output, "w", newline="") if a.output else sys.stdout, fieldnames=keys)
w.writeheader()
for r in res:
    w.writerow({k: (f"{v:.3f}" if isinstance(v, float) else v) for k, v in r.items()})
