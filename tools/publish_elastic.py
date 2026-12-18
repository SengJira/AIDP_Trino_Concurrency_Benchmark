#!/usr/bin/env python3
"""Index JMeter samples and Trino query stats from jmeter/results/<run>/ into Elasticsearch.

Auth: DSE_API_KEY (base64 "id:key") from the environment. Indices: perf-bench-jmeter, perf-bench-trino.
JMeter timestamps come from the load host's clock; --clock-offset-s is subtracted so both
indices line up with the Trino coordinator's clock.
"""
import argparse, csv, datetime as dt, json, os, re, sys
from pathlib import Path
import requests, urllib3

JMETER_MAP = {"properties": {
    "@timestamp": {"type": "date"}, "run": {"type": "keyword"}, "profile": {"type": "keyword"},
    "scenario": {"type": "keyword"}, "threads": {"type": "integer"}, "session": {"type": "keyword"},
    "label": {"type": "keyword"}, "success": {"type": "boolean"}, "response_code": {"type": "keyword"},
    "failure_message": {"type": "text"}, "error_class": {"type": "keyword"}, "elapsed_ms": {"type": "long"},
    "latency_ms": {"type": "long"}, "connect_ms": {"type": "long"}, "thread_name": {"type": "keyword"},
    "active_threads": {"type": "integer"}, "tier": {"type": "keyword"}, "gib": {"type": "float"},
    "hours": {"type": "integer"}}}
TRINO_MAP = {"properties": {
    "@timestamp": {"type": "date"}, "run": {"type": "keyword"}, "profile": {"type": "keyword"},
    "scenario": {"type": "keyword"}, "threads": {"type": "integer"}, "session": {"type": "keyword"},
    "query_id": {"type": "keyword"}, "state": {"type": "keyword"}, "resource_group_id": {"type": "keyword"},
    "created": {"type": "date"}, "started": {"type": "date"}, "end": {"type": "date"},
    "error_type": {"type": "keyword"}, "error_code": {"type": "keyword"},
    "wall_s": {"type": "float"}, "exec_s": {"type": "float"}, "queued_s": {"type": "float"},
    "analysis_s": {"type": "float"}, "planning_s": {"type": "float"}, "cpu_s": {"type": "float"},
    "physical_input_gib": {"type": "float"}, "peak_user_mem_gib": {"type": "float"},
    "physical_input_rows": {"type": "long"}}}
FLOATS = ["wall_s", "exec_s", "queued_s", "analysis_s", "planning_s", "cpu_s", "physical_input_gib", "peak_user_mem_gib"]


def iso(ts):
    return dt.datetime.fromisoformat(ts.replace(" ", "T")).isoformat() if ts else None


def error_class(msg):
    if not msg:
        return None
    m = re.sub(r"\d{8}_\d{6}_\d{5}_\w{5}", "<qid>", msg)
    m = re.sub(r"https?://\S+", "<url>", m)
    return re.sub(r"\d+(\.\d+)?", "<n>", m)[:200]


def run_meta(d):
    meta = {}
    f = d / "run_info.txt"
    if f.exists():
        for line in f.read_text().splitlines():
            k, sep, v = line.partition("=") if "=" in line else line.partition(":")
            if sep:
                meta[k.strip().lower()] = v.strip()
    return meta


def docs_for_run(d, a):
    meta = run_meta(d)
    m = re.search(r"_(\d+)t_", d.name)
    base = {"run": d.name, "profile": a.profile, "scenario": a.scenario or d.name.split("_")[0],
            "threads": int(m.group(1)) if m else None, "session": meta.get("session") or a.session}
    jtl = d / "results.jtl"
    if jtl.exists():
        with jtl.open(newline="") as fh:
            for i, r in enumerate(csv.DictReader(fh)):
                ts = int(r["timeStamp"]) - int(a.clock_offset_s * 1000)
                doc = dict(base, **{"@timestamp": dt.datetime.fromtimestamp(ts / 1000, dt.timezone.utc).isoformat(),
                    "label": r["label"], "success": r["success"] == "true", "response_code": r["responseCode"],
                    "failure_message": r["failureMessage"] or None, "error_class": error_class(r["failureMessage"]),
                    "elapsed_ms": int(r["elapsed"]), "latency_ms": int(r["Latency"] or 0),
                    "connect_ms": int(r["Connect"] or 0), "thread_name": r["threadName"],
                    "active_threads": int(r["allThreads"] or 0), "tier": r.get("tier"),
                    "gib": float(r["gib"]) if r.get("gib") else None,
                    "hours": int(r["hours"]) if r.get("hours") else None})
                yield "perf-bench-jmeter", f"{d.name}-{i}", doc
    st = d / "trino_stats.csv"
    if st.exists():
        with st.open(newline="") as fh:
            for r in csv.DictReader(fh):
                doc = dict(base, **{k: (r[k] or None) for k in r})
                for k in ("created", "started", "end"):
                    doc[k] = iso(r.get(k))
                for k in FLOATS:
                    doc[k] = float(r[k]) if r.get(k) else None
                doc["physical_input_rows"] = int(float(r["physical_input_rows"])) if r.get("physical_input_rows") else None
                doc["@timestamp"] = doc["created"]
                yield "perf-bench-trino", r["query_id"], doc


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("runs", nargs="+", help="jmeter/results/<run> directories")
    p.add_argument("--es", default="https://elasticsearch-https.ddse.lab9bgp.com")
    p.add_argument("--profile", required=True, help="smoke | reduced | full")
    p.add_argument("--scenario", help="R1, R2, F1, ... (default: run name prefix)")
    p.add_argument("--session", help="session properties used, if not in run_info.txt")
    p.add_argument("--clock-offset-s", type=float, default=0.0, help="load-host clock minus coordinator clock")
    p.add_argument("--insecure", action="store_true")
    a = p.parse_args()
    key = os.environ.get("DSE_API_KEY") or sys.exit("DSE_API_KEY is not set")
    s = requests.Session()
    s.headers.update({"Authorization": f"ApiKey {key}", "Content-Type": "application/json"})
    s.verify = not a.insecure
    if a.insecure:
        urllib3.disable_warnings()
    for idx, mp in (("perf-bench-jmeter", JMETER_MAP), ("perf-bench-trino", TRINO_MAP)):
        if s.head(f"{a.es}/{idx}").status_code == 404:
            r = s.put(f"{a.es}/{idx}", data=json.dumps({"mappings": mp}))
            r.raise_for_status()
            print(f"created {idx}")
        else:
            s.put(f"{a.es}/{idx}/_mapping", data=json.dumps(mp)).raise_for_status()
    for d in map(Path, a.runs):
        lines, n = [], {}
        for idx, _id, doc in docs_for_run(d, a):
            lines += [json.dumps({"index": {"_index": idx, "_id": _id}}), json.dumps(doc)]
            n[idx] = n.get(idx, 0) + 1
        if not lines:
            continue
        for i in range(0, len(lines), 2000):
            r = s.post(f"{a.es}/_bulk", data="\n".join(lines[i:i + 2000]) + "\n")
            r.raise_for_status()
            if r.json().get("errors"):
                bad = [it for it in r.json()["items"] if "error" in next(iter(it.values()))][:3]
                sys.exit(f"bulk errors in {d.name}: {bad}")
        print(f"{d.name}: " + ", ".join(f"{k}={v}" for k, v in n.items()))


if __name__ == "__main__":
    main()
