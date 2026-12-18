#!/usr/bin/env python3
"""Run the first 24 GiB query by hand: result shape, join counts and row stats (Step 1 check)."""
import os, time, warnings
import requests, trino

warnings.filterwarnings("ignore")
u, pw = os.environ["DDAE_USER"], os.environ["DDAE_PASSWORD"]
here = os.path.dirname(os.path.abspath(__file__))
sql = open(os.path.join(here, "../../queries_24g.csv")).readlines()[1].rstrip("\n").split("|", 4)[4]
c = trino.dbapi.connect(host="ddae.lab9bgp.com", port=443, http_scheme="https", user=u,
                        auth=trino.auth.BasicAuthentication(u, pw), verify=False, client_tags=["bench", "manual"])
cur = c.cursor()
t = time.time()
cur.execute(sql)
rows = cur.fetchall()
el = time.time() - t
cols = [d[0] for d in cur.description]
i = {k: n for n, k in enumerate(cols)}
print(f"{len(rows)} rows x {len(cols)} cols in {el:.0f}s; first cols {cols[:9]}")
print("rec_count total", sum(r[i["rec_count"]] for r in rows),
      "| rows with null prot_type_name", sum(1 for r in rows if r[0] is None),
      "| rows with null protocol", sum(1 for r in rows if r[1] is None))
print("count(d.application) total", sum(r[8] for r in rows), "| count(c.device_model) total", sum(r[9] for r in rows))
print("rank max", max(r[-1] for r in rows))
s = requests.Session()
s.auth, s.verify = (u, pw), False
s.headers["X-Trino-User"] = u
qs = s.get(f"https://ddae.lab9bgp.com/v1/query/{cur.query_id}", timeout=30).json().get("queryStats", {})
print({k: qs.get(k) for k in ("elapsedTime", "queuedTime", "planningTime", "physicalInputDataSize",
                              "physicalInputPositions", "peakUserMemoryReservation", "totalCpuTime")})
