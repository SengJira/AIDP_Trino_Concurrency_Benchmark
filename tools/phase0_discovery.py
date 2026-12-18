#!/usr/bin/env python3
"""Phase 0 discovery: read-only checks against the Trino/Starburst coordinator.
Credentials come from DDAE_USER / DDAE_PASSWORD; nothing is written anywhere."""
import os
import sys

import trino
from trino.auth import BasicAuthentication

host = sys.argv[1] if len(sys.argv) > 1 else "ddae.lab9bgp.com"
verify = os.environ.get("TRINO_VERIFY", "1") == "1"
if not verify:
    import urllib3
    urllib3.disable_warnings()


def connect(catalog=None):
    return trino.dbapi.connect(host=host, port=443, http_scheme="https", user=os.environ["DDAE_USER"],
                               auth=BasicAuthentication(os.environ["DDAE_USER"], os.environ["DDAE_PASSWORD"]),
                               catalog=catalog, verify=verify)


def q(sql, catalog=None):
    cur = connect(catalog).cursor()
    try:
        cur.execute(sql)
        return cur.fetchall()
    except Exception as e:  # noqa: BLE001
        return f"ERROR {type(e).__name__}: {str(e)[:400]}"


def show(title, res):
    print(f"\n## {title}")
    if isinstance(res, str):
        print(res)
    else:
        for r in res:
            print("  ", r)


show("nodes", q("SELECT node_id, node_version, coordinator, state FROM system.runtime.nodes"))
cats = q("SHOW CATALOGS")
show("catalogs", cats)
if isinstance(cats, str):
    sys.exit(1)
show("catalog connectors", q("SELECT catalog_name, connector_name FROM system.metadata.catalogs"))
for (c,) in cats:
    if c in ("system", "tpch", "tpcds", "jmx"):
        continue
    schemas = q(f'SHOW SCHEMAS FROM "{c}"')
    show(f"schemas in {c}", schemas)
    if isinstance(schemas, list):
        for (s,) in schemas:
            if s == "information_schema":
                continue
            show(f"SHOW CREATE SCHEMA {c}.{s}", q(f'SHOW CREATE SCHEMA "{c}"."{s}"'))
show("tpch schemas", q("SHOW SCHEMAS FROM tpch"))
show("system.runtime.queries readable (count by user/state)",
     q("SELECT \"user\", state, count(*) FROM system.runtime.queries GROUP BY 1, 2 ORDER BY 3 DESC"))
