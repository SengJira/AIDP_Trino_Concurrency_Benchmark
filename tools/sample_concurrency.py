#!/usr/bin/env python3
"""Sample running / queued benchmark queries every --interval seconds until killed.

Uses the coordinator's REST query list (/v1/query): SQL on system.runtime.queries from the same user
would itself wait in the benchmark's resource group. Reads DDAE_USER / DDAE_PASSWORD from the environment.
"""
import argparse, csv, datetime as dt, os, sys, time, warnings
import requests

MARKER = "dw_rank_in_protocol"
DONE = ("FINISHED", "FAILED")
UNITS = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600, "d": 86400}


def dur_s(v):
    v = str(v or "0s")
    for u in sorted(UNITS, key=len, reverse=True):
        if v.endswith(u):
            return float(v[: -len(u)]) * UNITS[u]
    return 0.0


p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--host", default="ddae.lab9bgp.com")
p.add_argument("--port", type=int, default=443)
p.add_argument("--insecure", action="store_true")
p.add_argument("--interval", type=float, default=30)
p.add_argument("-o", "--output", required=True)
a = p.parse_args()
warnings.filterwarnings("ignore")
me = os.environ["DDAE_USER"]
s = requests.Session()
s.auth, s.verify = (me, os.environ["DDAE_PASSWORD"]), not a.insecure
s.headers["X-Trino-User"] = me
fields = ["ts", "running", "queued", "other_active", "groups", "with_queued_time"]  # with_queued_time: queued for more than 1 s
new = not os.path.exists(a.output) or os.path.getsize(a.output) == 0
with open(a.output, "a", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fields)
    if new:
        w.writeheader()
    while True:
        t0 = time.time()
        try:
            r = s.get(f"https://{a.host}:{a.port}/v1/query", timeout=60)
            r.raise_for_status()
            qs = [q for q in r.json() if q["state"] not in DONE and MARKER in q.get("query", "") and "system.runtime" not in q.get("query", "")
                  and (q.get("session") or {}).get("user") == me]
            run = sum(q["state"] == "RUNNING" for q in qs)
            queued = sum(q["state"] in ("QUEUED", "WAITING_FOR_RESOURCES") for q in qs)
            w.writerow({"ts": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                        "running": run, "queued": queued, "other_active": len(qs) - run - queued,
                        "groups": ";".join(sorted({".".join(q.get("resourceGroupId") or []) for q in qs})),
                        "with_queued_time": sum(dur_s((q.get("queryStats") or {}).get("queuedTime")) > 1 for q in qs)})
            f.flush()
        except Exception as e:
            print(f"sample failed: {str(e)[:150]}", file=sys.stderr)
        time.sleep(max(0.0, a.interval - (time.time() - t0)))
