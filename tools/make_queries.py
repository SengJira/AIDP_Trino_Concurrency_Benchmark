#!/usr/bin/env python3
"""
Build the JMeter query CSV (tier|gib|days|hours|sql), same format as the
customer's queries_light_360.csv.

Each query reads a run of consecutive hourly partitions that adds up to
~--target-gib, and no two queries read the same partition (cold reads, no
cache reuse), exactly like the customer file. When a run crosses midnight the
WHERE clause gets two (year, month, day, hour IN ...) groups, as in the original.

Partition sizes come from either:
  --from-trino      measure real sizes from the table metadata (recommended)
  --gib-per-hour X  assume every hour is X GiB (offline)

Examples
  python make_queries.py --from-trino --host trino.lab --user me --ask-password \
      --catalog iceberg --schema benchmark --count 360 --target-gib 24 -o queries_360.csv
  python make_queries.py --gib-per-hour 8 --start 2027-06-01 --days 61 \
      --catalog iceberg --schema benchmark --count 360 -o queries_360.csv
"""
import argparse
import datetime as dt
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def where_clause(hours):
    groups, cur = [], None
    for ts in hours:
        key = (ts.year, ts.month, ts.day)
        if cur is None or cur[0] != key:
            cur = (key, [])
            groups.append(cur)
        cur[1].append(ts.hour)
    parts = [f"(raw.year = {y} AND raw.month = {m} AND raw.day = {d} AND raw.hour IN ({', '.join(map(str, hs))}))"
             for (y, m, d), hs in groups]
    return "(" + " OR ".join(parts) + ")", len(groups)


def sizes_from_trino(a):
    import generate_data as g
    conn = g.connect(a)
    cur = conn.cursor()
    t = f'{a.catalog}.{a.schema}."b_detail_ufdr_other_1$partitions"'
    if a.connector == "iceberg":
        cur.execute(f"SELECT partition.year, partition.month, partition.day, partition.hour, total_size FROM {t}")
    else:
        cur.execute(f'SELECT year, month, day, hour, sum(sz) FROM (SELECT DISTINCT year, month, day, hour, "$path", "$file_size" AS sz '
                    f"FROM {a.catalog}.{a.schema}.b_detail_ufdr_other_1) GROUP BY 1, 2, 3, 4")
    out = {}
    for y, m, d, h, size in cur.fetchall():
        out[dt.datetime(y, m, d, h)] = (size or 0) / 2**30
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", default="benchmark")
    p.add_argument("--connector", choices=["iceberg", "hive"], default="iceberg")
    p.add_argument("--count", type=int, default=360, help="number of queries (>= max JMeter threads)")
    p.add_argument("--target-gib", type=float, default=24.0, help="GiB per query (customer: ~24)")
    p.add_argument("--max-hours", type=int, default=9, help="max partitions per query (customer: 9)")
    p.add_argument("--tier", default="light")
    p.add_argument("--wrap", action="store_true",
                   help="if partitions run out, start again from the first hour (re-reads data -> cache effects)")
    p.add_argument("-o", "--output", default="queries.csv")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--from-trino", action="store_true")
    src.add_argument("--gib-per-hour", type=float)
    p.add_argument("--start", default="2027-06-01")
    p.add_argument("--days", type=int, default=61)
    # connection (only for --from-trino)
    p.add_argument("--host", default="localhost")
    p.add_argument("--port", type=int, default=443)
    p.add_argument("--user", default=os.environ.get("TRINO_USER", "bench"))
    p.add_argument("--password")
    p.add_argument("--ask-password", action="store_true")
    p.add_argument("--https", action="store_true")
    p.add_argument("--insecure", action="store_true")
    a = p.parse_args()

    if a.from_trino:
        sizes = sizes_from_trino(a)
    else:
        start = dt.datetime.strptime(a.start, "%Y-%m-%d")
        sizes = {start + dt.timedelta(hours=h): a.gib_per_hour for h in range(a.days * 24)}
    if not sizes:
        sys.exit("no partitions found")
    hours = sorted(sizes)
    tmpl = open(os.path.join(HERE, "query_template.sql")).read().strip()
    fqn = f"{a.catalog}.{a.schema}"

    rows, i, wrapped = [], 0, False
    while len(rows) < a.count:
        run, gib = [], 0.0
        while i < len(hours) and gib < a.target_gib and len(run) < a.max_hours:
            # stop at gaps in the hour sequence
            if run and hours[i] - run[-1] != dt.timedelta(hours=1):
                break
            run.append(hours[i])
            gib += sizes[hours[i]]
            i += 1
        if run:
            w, ndays = where_clause(run)
            rows.append((a.tier, f"{gib:.1f}", ndays, len(run), tmpl.format(fq=fqn, where=w)))
        if i >= len(hours):
            if not a.wrap:
                break
            i, wrapped = 0, True

    with open(a.output, "w", encoding="utf-8", newline="\n") as f:
        f.write("tier|gib|days|hours|sql\n")
        for r in rows:
            assert "|" not in r[4]
            f.write("|".join(map(str, r)) + "\n")

    total = sum(float(r[1]) for r in rows)
    print(f"wrote {len(rows)} queries to {a.output}: {total:,.0f} GiB total, "
          f"avg {total / len(rows):.1f} GiB/query, {sum(r[3] for r in rows)} partitions")
    if len(rows) < a.count:
        print(f"WARNING: only {len(rows)} queries fit in the data ({len(hours)} hours). "
              f"Load more days, lower --target-gib, or use --wrap.")
    if wrapped:
        print("NOTE: --wrap re-used partitions; later queries may hit caches.")
    for n in (50, 100, 200, 350):
        if n <= len(rows):
            print(f"  first {n:>3} queries scan {sum(float(r[1]) for r in rows[:n]):,.0f} GiB")


if __name__ == "__main__":
    main()
