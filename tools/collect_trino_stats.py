#!/usr/bin/env python3
"""
Pull per-query timings for a benchmark run from Trino and summarise where the time went:
queued (resource groups) / analysis + planning (optimizer) / execution, plus errors.

Reads the coordinator's REST query list (/v1/query), which keeps only recent queries
(query.max-history, default 100, and query.min-expire-age, default 15m): run it during and RIGHT AFTER each run. For 200+ query
runs raise query.max-history on the coordinator (e.g. 2000) or use Starburst query history.

  python collect_trino_stats.py --host trino.lab --user me --ask-password \
      --since 2026-12-01T09:00:00+07:00 -o run_200_trino.csv [--details]

--details also calls the REST API /v1/query/<id> for CPU time, physical input bytes and rows,
and peak memory (needs a user allowed to view those queries).
"""
import argparse
import csv
import getpass
import os
import re
import sys

MARKER = "dw_rank_in_protocol"   # unique text in the benchmark query

UNITS_S = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600, "d": 86400}
UNITS_B = {"B": 1, "kB": 2**10, "MB": 2**20, "GB": 2**30, "TB": 2**40, "PB": 2**50}


def dur_s(v):
    m = re.match(r"([\d.]+)\s*([a-z]+)", str(v or ""))
    return float(m.group(1)) * UNITS_S[m.group(2)] if m else None


def size_b(v):
    m = re.match(r"([\d.]+)\s*([A-Za-z]+)", str(v or ""))
    return float(m.group(1)) * UNITS_B.get(m.group(2), 1) if m else None


def pct(xs, p):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = (len(xs) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", required=True)
    p.add_argument("--port", type=int, default=443)
    p.add_argument("--user", default=os.environ.get("TRINO_USER", getpass.getuser()))
    p.add_argument("--password")
    p.add_argument("--ask-password", action="store_true")
    p.add_argument("--https", action="store_true")
    p.add_argument("--insecure", action="store_true")
    p.add_argument("--since", required=True, help="ISO time with offset, e.g. 2026-12-01T09:00:00+07:00")
    p.add_argument("--until", help="ISO time with offset (default: now)")
    p.add_argument("--query-user", help="only queries from this user (default: --user)")
    p.add_argument("--details", action="store_true")
    p.add_argument("--workers", type=int, default=1, help="active workers, for per-worker rates (lab: 1)")
    p.add_argument("-o", "--output", default="trino_query_stats.csv")
    a = p.parse_args()

    import datetime as dt
    import requests
    pw = a.password or os.environ.get("TRINO_PASSWORD")
    if a.ask_password and not pw:
        pw = getpass.getpass("Trino password: ")
    scheme = "https" if (pw or a.https) else "http"
    base = f"{scheme}://{a.host}:{a.port}"
    s = requests.Session()
    s.headers["X-Trino-User"] = a.user
    if pw:
        s.auth = (a.user, pw)
    s.verify = not a.insecure
    # REST API, not system.runtime.queries: SQL from this user would wait behind the benchmark in its resource group.
    ts = lambda v: dt.datetime.fromisoformat(v.replace("Z", "+00:00")) if v else None
    since, until = ts(a.since), ts(a.until)
    quser = a.query_user or a.user
    listing = s.get(f"{base}/v1/query", timeout=120)
    listing.raise_for_status()
    rows = []
    for q in listing.json():
        st = q.get("queryStats") or {}
        created = ts(st.get("createTime"))
        if (MARKER not in q.get("query", "") or "system.runtime.queries" in q.get("query", "")
                or (q.get("session") or {}).get("user") != quser or not created or created < since
                or (until and created > until)):
            continue
        rows.append({"query_id": q["queryId"], "state": q["state"],
                     "resource_group_id": ".".join(q.get("resourceGroupId") or []),
                     "created": created, "started": None, "end": ts(st.get("endTime")),
                     "error_type": q.get("errorType"), "error_code": (q.get("errorCode") or {}).get("name"),
                     "queued_s": dur_s(st.get("queuedTime")) or 0, "analysis_s": dur_s(st.get("analysisTime")) or 0,
                     "planning_s": dur_s(st.get("planningTime")) or 0, "cpu_s": dur_s(st.get("totalCpuTime")),
                     "physical_input_gib": (size_b(st.get("physicalInputDataSize")) or 0) / 2**30,
                     "peak_user_mem_gib": (size_b(st.get("peakUserMemoryReservation")) or 0) / 2**30})
    rows.sort(key=lambda r: r["created"])
    if not rows:
        sys.exit("no benchmark queries found in the coordinator's query list for that window (already expired?)")
    workers = a.workers

    if a.details:
        for r in rows:
            try:
                info = s.get(f"{base}/v1/query/{r['query_id']}", timeout=60).json()
                qs = info.get("queryStats", {})
                r["started"] = ts(qs.get("executionStartTime"))
                r["end"] = ts(qs.get("endTime")) or r["end"]
                r["error_type"] = info.get("errorType") or r["error_type"]
                r["error_code"] = (info.get("errorCode") or {}).get("name") or r["error_code"]
                r["cpu_s"] = dur_s(qs.get("totalCpuTime"))
                r["physical_input_gib"] = (size_b(qs.get("physicalInputDataSize")) or 0) / 2**30
                r["physical_input_rows"] = qs.get("physicalInputPositions")
                r["peak_user_mem_gib"] = (size_b(qs.get("peakUserMemoryReservation")) or 0) / 2**30
            except Exception as e:  # keep going; details are optional
                r["details_error"] = str(e)[:120]
    for r in rows:
        r["wall_s"] = (r["end"] - r["created"]).total_seconds() if r["end"] else None
        r["exec_s"] = (r["end"] - r["started"]).total_seconds() if r["end"] and r["started"] else None

    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(a.output, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)

    states = {}
    for r in rows:
        key = r["state"] if r["state"] != "FAILED" else f"FAILED {r['error_code']}"
        states[key] = states.get(key, 0) + 1
    print(f"{len(rows)} benchmark queries, {workers} active workers -> {a.output}")
    print("states:", ", ".join(f"{k}: {v}" for k, v in sorted(states.items())))
    print(f"\n{'phase (seconds)':<20}{'p50':>10}{'p90':>10}{'max':>10}")
    for k in ("queued_s", "analysis_s", "planning_s", "exec_s", "wall_s", "cpu_s"):
        xs = [r.get(k) for r in rows]
        if any(x is not None for x in xs):
            print(f"{k:<20}" + "".join(f"{(pct(xs, q) or 0):>10.1f}" for q in (0.5, 0.9, 1.0)))
    if a.details:
        gib = sum(r.get("physical_input_gib") or 0 for r in rows)
        nrows = sum(r.get("physical_input_rows") or 0 for r in rows)
        ok = [r for r in rows if r["state"] == "FINISHED" and r["created"] and r["end"]]
        if ok:
            span = (max(r["end"] for r in ok) - min(r["created"] for r in rows)).total_seconds()
            print(f"\nphysical input {gib:,.0f} GiB over {span:,.0f}s -> {gib / span:.2f} GiB/s "
                  f"({gib / span / max(workers, 1):.2f} GiB/s per worker)")
            print(f"rows read {nrows:,.0f} -> {nrows / span:,.0f} rows/s "
                  f"({nrows / span / max(workers, 1):,.0f} rows/s per worker)")


if __name__ == "__main__":
    main()
