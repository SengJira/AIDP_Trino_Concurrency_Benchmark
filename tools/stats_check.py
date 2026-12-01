#!/usr/bin/env python3
"""How many columns of the fact table have NDV statistics. Needs DDAE_USER / DDAE_PASSWORD."""
import os, sys, warnings
import trino
warnings.filterwarnings("ignore")
u = os.environ["DDAE_USER"]
table = sys.argv[1] if len(sys.argv) > 1 else "js_financial_ice.benchmark_reduced.b_detail_ufdr_other_1"
c = trino.dbapi.connect(host="ddae.lab9bgp.com", port=443, user=u, http_scheme="https",
                        auth=trino.auth.BasicAuthentication(u, os.environ["DDAE_PASSWORD"]), verify=False).cursor()
c.execute(f"SHOW STATS FOR {table}")
r = c.fetchall()
cols = [x for x in r if x[0]]
print(f"{table}: columns with NDV {sum(1 for x in cols if x[2] is not None)} of {len(cols)}, rows {r[-1][4]}")
