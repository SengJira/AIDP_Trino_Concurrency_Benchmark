#!/usr/bin/env python3
"""
Compare one or more JMeter result files (.jtl, CSV format) from benchmark runs.

  python analyze_jtl.py results/run_*/results.jtl
  python analyze_jtl.py results/run_*/results.jtl --md summary.md

Per run: queries, passed/failed, total run time (first start -> last end),
response-time percentiles, connect time, GiB scanned by passed queries and the
effective scan rate (needs the gib column, which run_steps adds via sample_variables),
plus errors grouped by type (query ids, hosts and numbers stripped).
"""
import argparse
import csv
import os
import re
import sys
from collections import Counter


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    k = (len(xs) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def norm_error(msg):
    m = msg or ""
    m = re.sub(r"\(#?\d{8}_\d{6}_\d+_\w+\)", "(#QUERY)", m)
    m = re.sub(r"\d{8}_\d{6}_\d+_\w+(\.\d+)*", "QUERY", m)
    m = re.sub(r"https?://[^\s\\]+", "URL", m)
    m = re.sub(r"\d+(\.\d+)?", "N", m)
    m = m.replace("\\n", " ").replace("\n", " ")
    return re.sub(r"\s+", " ", m).strip()[:180]


def load(path):
    csv.field_size_limit(sys.maxsize)
    with open(path, newline="", encoding="utf-8", errors="replace") as f:
        rows = list(csv.DictReader(f))
    if not rows or "elapsed" not in rows[0]:
        sys.exit(f"{path}: not a CSV .jtl with a header row")
    return rows


def summarise(path):
    rows = load(path)
    ok = [r for r in rows if r.get("success", "").lower() == "true"]
    bad = [r for r in rows if r.get("success", "").lower() != "true"]
    # JMeter timeStamp = sample start (default); end = start + elapsed
    starts = [int(r["timeStamp"]) for r in rows]
    ends = [int(r["timeStamp"]) + int(r["elapsed"]) for r in rows]
    span = (max(ends) - min(starts)) / 1000
    el_ok = [int(r["elapsed"]) / 1000 for r in ok]
    el_bad = [int(r["elapsed"]) / 1000 for r in bad]
    conn = [int(r.get("Connect") or 0) / 1000 for r in rows]
    threads = max(int(r.get("allThreads") or 0) for r in rows)
    gib_ok = sum(float(r["gib"]) for r in ok if r.get("gib")) if "gib" in rows[0] else None
    errs = Counter(norm_error(r.get("failureMessage") or r.get("responseMessage")) for r in bad)
    return dict(name=os.path.basename(os.path.dirname(os.path.abspath(path))) or path, n=len(rows),
                threads=threads, ok=len(ok), bad=len(bad), span=span, el_ok=el_ok, el_bad=el_bad,
                conn=conn, gib_ok=gib_ok, errs=errs)


def fmt(x):
    return "-" if x != x else f"{x:,.0f}"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("jtl", nargs="+")
    p.add_argument("--md", help="also write the summary as Markdown to this file")
    a = p.parse_args()

    runs = [summarise(f) for f in a.jtl]
    out = []
    out.append("| Run | Peak threads | Queries | Passed | Failed | Run time (s) | Passed p50 / p90 / max (s) "
               "| Failed p50 (s) | Connect p50 (s) | GiB scanned (passed) | GiB/s |")
    out.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for r in runs:
        rate = r["gib_ok"] / r["span"] if r["gib_ok"] is not None and r["span"] else float("nan")
        gib = "-" if r["gib_ok"] is None else f"{r['gib_ok']:,.0f}"
        rate_s = "-" if rate != rate else f"{rate:.2f}"
        el = r["el_ok"]
        out.append(
            f"| {r['name']} | {r['threads']} | {r['n']} | {r['ok']} | {r['bad']} ({100 * r['bad'] / r['n']:.0f}%) "
            f"| {fmt(r['span'])} | {fmt(pct(el, .5))} / {fmt(pct(el, .9))} / {fmt(max(el, default=float('nan')))} "
            f"| {fmt(pct(r['el_bad'], .5))} | {pct(r['conn'], .5):.1f} | {gib} | {rate_s} |")
    for r in runs:
        if r["errs"]:
            out.append(f"\n**{r['name']} errors**")
            for msg, c in r["errs"].most_common(8):
                out.append(f"- {c} x `{msg}`")
    text = "\n".join(out)
    print(text)
    if a.md:
        with open(a.md, "w", encoding="utf-8") as f:
            f.write(text + "\n")


if __name__ == "__main__":
    main()
