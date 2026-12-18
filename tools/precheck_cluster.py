#!/usr/bin/env python3
"""List active Trino queries before a load test. Exit 2 if other users have queries running.

Reads DDAE_USER / DDAE_PASSWORD from the environment.
"""
import argparse, os, sys, warnings
import trino
from trino.auth import BasicAuthentication

ACTIVE = "('QUEUED','WAITING_FOR_RESOURCES','DISPATCHING','PLANNING','STARTING','RUNNING','FINISHING')"

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--host", default="ddae.lab9bgp.com")
p.add_argument("--port", type=int, default=443)
p.add_argument("--insecure", action="store_true")
a = p.parse_args()
warnings.filterwarnings("ignore")
me = os.environ["DDAE_USER"]
cur = trino.dbapi.connect(host=a.host, port=a.port, http_scheme="https", user=me,
                          auth=BasicAuthentication(me, os.environ["DDAE_PASSWORD"]),
                          verify=not a.insecure).cursor()
cur.execute(f"""SELECT "user", state, count(*) FROM system.runtime.queries
                WHERE state IN {ACTIVE} AND query NOT LIKE '%system.runtime.queries%'
                GROUP BY 1, 2 ORDER BY 1, 2""")
rows = cur.fetchall()
cur.execute("SELECT count(*) FROM system.runtime.nodes WHERE coordinator = false AND state = 'active'")
print(f"active workers: {cur.fetchone()[0]}")
for u, s, n in rows:
    print(f"active: user={u} state={s} queries={n}")
others = [r for r in rows if r[0] != me]
mine = sum(r[2] for r in rows if r[0] == me)
if mine:
    print(f"WARNING: {mine} of your own queries are still active (loader or a previous run?)")
sys.exit(2 if others else 0)
