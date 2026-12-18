#!/usr/bin/env python3
"""Progress of running Trino queries (splits done / total, GiB read). Needs DDAE_USER / DDAE_PASSWORD."""
import os, sys, warnings
import trino
warnings.filterwarnings("ignore")
u = os.environ["DDAE_USER"]
c = trino.dbapi.connect(host=sys.argv[1] if len(sys.argv) > 1 else "ddae.lab9bgp.com", port=443, user=u,
                        http_scheme="https", auth=trino.auth.BasicAuthentication(u, os.environ["DDAE_PASSWORD"]),
                        verify=False).cursor()
c.execute("""SELECT q.user, date_diff('second', q.created, now()), sum(t.splits), sum(t.completed_splits),
       round(sum(t.physical_input_bytes) / power(2, 30), 1), substr(q.query, 1, 80)
FROM system.runtime.queries q JOIN system.runtime.tasks t ON t.query_id = q.query_id
WHERE q.state = 'RUNNING' AND q.query NOT LIKE '%system.runtime%'
GROUP BY q.query_id, q.user, q.created, q.query""")
for user, age, splits, done, gib, sql in c.fetchall():
    print(f"{user} age={age}s splits={done}/{splits} read={gib} GiB :: {sql}")
