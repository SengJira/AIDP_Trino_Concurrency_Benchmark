#!/usr/bin/env python3
"""
Create the benchmark schema and synthetic data on any Trino / Starburst cluster.

It recreates the 5 lookup tables and the wide fact table
`b_detail_ufdr_other_1` (174 data columns, partitioned year/month/day/hour)
that the customer benchmark query reads. Data is generated *inside* Trino,
one INSERT per hourly partition, so nothing has to be uploaded.

Typical flow
  1. Calibrate: load 1 hour, see how many GiB it produced
       python generate_data.py --host trino.lab --user me --catalog iceberg \
           --schema bench --start 2027-06-01 --hours 1 --rows-per-hour 2000000 --calibrate
  2. Load the full range with the rows/hour that gives the GiB/hour you want
       python generate_data.py ... --start 2027-06-01 --days 61 --rows-per-hour <N> --parallel 4
  3. (optional) python generate_data.py ... --analyze-only

Use --print-sql to only print the SQL (run it yourself in the Trino CLI / Starburst UI).
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import getpass
import math
import os
import sys
import time

# ---------------------------------------------------------------------------
# Lookup table sizes (cardinalities drive GROUP BY / join build sizes)
# ---------------------------------------------------------------------------
N_PROT_CATEGORY = 30
N_PROT_TYPE = 300
N_APPLICATION = 10000
N_APP_GROUP = 200
TAC_BASE = 35000000          # 8-digit TAC codes TAC_BASE .. TAC_BASE+devices-1

# ---------------------------------------------------------------------------
# Fact table columns: (name, type, generator expression)
# Expressions may use {hour_epoch} (unix seconds of the partition hour)
# and {devices} (number of device rows).
# ---------------------------------------------------------------------------
def ip():
    return ("concat(cast(10 + random(200) AS varchar), '.', cast(random(256) AS varchar), '.', "
            "cast(random(256) AS varchar), '.', cast(random(256) AS varchar))")

def num(n, null_pct=0):
    e = f"random(cast({n} AS bigint))"
    return f"if(random() < {null_pct}, NULL, {e})" if null_pct else e

V, B = "varchar", "bigint"
COLUMNS = [
    ("l4_dw_throughput", B, num(50_000_000)),
    ("l4_ul_throughput", B, num(10_000_000)),
    ("begin_time", B, "{hour_epoch} + random(3600)"),
    ("end_time", B, "{hour_epoch} + 3600 + random(600)"),
    ("l4_dw_packets", B, num(200_000)),
    ('"timestamp"', B, "(cast({hour_epoch} AS bigint) + random(3600)) * 1000"),
    ("batch_no", B, num(100_000)),
    ("ggsn_id", B, num(64)),
    ("sgsn_id", B, num(64)),
    ("begin_time_msel", B, num(1000)),
    ("end_time_msel", B, num(1000)),
    ("prot_category", B, f"1 + random({N_PROT_CATEGORY})"),
    ("prot_type", B, f"1 + random({N_PROT_TYPE})"),
    ("l7_carrier_prot", B, num(50)),
    ("msisdn", V, "concat('976', lpad(cast(random(100000000) AS varchar), 8, '0'))"),
    ("imsi", V, "concat('42899', lpad(cast(random(cast(10000000000 AS bigint)) AS varchar), 10, '0'))"),
    ("imei", V, f"concat(cast({TAC_BASE} + random({{devices}}) AS varchar), lpad(cast(random(10000000) AS varchar), 7, '0'))"),
    ("roam_direction", B, num(3)),
    ("ms_ip", V, ip()),
    ("server_ip", V, ip()),
    ("ms_port", B, num(65536)),
    ("server_port", B, "element_at(ARRAY[80, 443, 8080, 53, 5228, 1935], 1 + random(6))"),
    ("apn", V, "element_at(ARRAY['internet', 'ims', 'mms', 'wap', 'iot.corp'], 1 + random(5))"),
    ("sgsn_user_ip", V, ip()),
    ("ggsn_user_ip", V, ip()),
    ("mcc", V, "'428'"),
    ("mnc", V, "element_at(ARRAY['99', '88', '98', '91'], 1 + random(4))"),
    ("rat", B, num(10)),
    ("lac", B, num(65536)),
    ("rac", B, num(256)),
    ("sac", B, num(65536)),
    ("ci", B, num(65536)),
    ("l4_type", B, num(3)),
    ("l4_ul_goodput", B, num(5_000_000)),
    ("l4_dw_goodput", B, num(40_000_000)),
    ("l4_ul_packets", B, num(100_000)),
    ("tcp_conn_states", B, num(8)),
    ("tcp_conn_times", B, num(20)),
    ("tcp_conn_2_failed_times", B, num(5)),
    ("tcp_conn_3_failed_times", B, num(5)),
    ("tac", B, num(65536)),
    ("eci", B, num(268_435_456)),
    ("tcp_rtt_step1", B, num(500)),
    ("tcp_ul_retrans_withpl", B, num(1000)),
    ("tcp_dw_retrans_withpl", B, num(1000)),
    ("tcp_ul_packages_withpl", B, num(100_000)),
    ("tcp_dw_packages_withpl", B, num(200_000)),
    ("tcp_fst_syn_direction", B, num(2)),
    ("ran_ne_id", B, num(100_000)),
    ("ran_ne_user_ip", V, ip()),
    ("tcp_rtt", B, num(1000)),
    ("tcp_ul_outofsequ", B, num(500)),
    ("tcp_dw_outofsequ", B, num(500)),
    ("tcp_win_size", B, num(65536)),
    ("interfaceid", B, num(20)),
    ("homemcc", V, "'428'"),
    ("homemnc", V, "element_at(ARRAY['99', '88', '98', '91'], 1 + random(4))"),
    ("host", V, "concat('h', cast(random(20000) AS varchar), '.example.com')"),
    ("user_agent", V, "element_at(ARRAY['okhttp/4.9', 'Mozilla/5.0 (Linux; Android 13)', 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)', 'Dalvik/2.1.0', 'curl/8.0'], 1 + random(5))"),
    ("fst_uri", V, "concat('/api/v', cast(random(5) AS varchar), '/r/', cast(random(200000) AS varchar))"),
] + [(f"layer{i}id", B, num(1000)) for i in range(1, 7)] + [
    (c, B, num(n, 0.05)) for c, n in [
        ("ms_win_stat_total_num", 1000), ("ms_win_stat_small_num", 1000),
        ("ms_ack_to_1stget_delay", 5000), ("server_ack_to_1stdata_delay", 5000),
        ("avg_ul_rtt", 1000), ("avg_dw_rtt", 1000), ("ul_rtt_long_num", 100), ("dw_rtt_long_num", 100),
        ("ul_rtt_stat_num", 1000), ("dw_rtt_stat_num", 1000),
        ("user_probe_ul_lost_pkt", 100), ("server_probe_ul_lost_pkt", 100),
        ("server_probe_dw_lost_pkt", 100), ("user_probe_dw_lost_pkt", 100),
    ]
] + [
    ("charging_characteristics", V, "element_at(ARRAY['0800', '0400', '0A00'], 1 + random(3))"),
] + [
    (c, B, num(n, 0.05)) for c, n in [
        ("l7_ul_goodput_full_mss", 5_000_000), ("datatrans_ul_duration", 600_000),
        ("l7_dw_goodput_full_mss", 40_000_000), ("datatrans_dw_duration", 600_000),
        ("ul_smallpacket_num", 10_000), ("dw_smallpacket_num", 10_000),
        ("dl_serious_out_of_order_num", 100), ("dl_slight_out_of_order_num", 100),
        ("dl_flight_total_size", 10_000_000), ("dl_flight_total_num", 10_000), ("dl_max_flight_size", 1_000_000),
        ("ul_serious_out_of_order_num", 100), ("ul_slight_out_of_order_num", 100),
        ("ul_flight_total_size", 10_000_000), ("ul_flight_total_num", 10_000), ("ul_max_flight_size", 1_000_000),
        ("user_dl_slight_out_of_order_packets", 100), ("server_ul_slight_out_of_order_packets", 100),
        ("dl_continuous_retransmission_delay", 5000), ("server_hungry_delay", 5000),
    ]
] + [
    ("sv", V, "lpad(cast(random(100) AS varchar), 2, '0')"),
    ("first_sai_cgi_ecgi", V, "concat('428-99-', cast(random(268435456) AS varchar))"),
    ("first_rat", B, num(10)),
    ("last_sai_cgi_ecgi", V, "concat('428-99-', cast(random(268435456) AS varchar))"),
    ("last_rat", B, num(10)),
    ("app_id", B, f"1 + random({N_APPLICATION})"),
] + [
    (c, B, num(n, 0.05)) for c, n in [
        ("dns2syn", 5000), ("download_type", 10), ("file_size_catgory", 10),
        ("avg_ul_rtt_micro_sec", 1_000_000), ("avg_dw_rtt_micro_sec", 1_000_000),
        ("clienthello_counts", 20), ("finish_counts", 20), ("totaldelays_of_shakehands", 10_000),
        ("bytesof_2drection_durhandshake", 100_000), ("https_failcode", 50), ("arp", 16),
        ("traffic_class_neg", 4), ("thp_neg", 4), ("qci_neg", 10),
        ("avg_ul_interval", 10_000), ("avg_dl_interval", 10_000), ("avg_ul_jitter", 1000), ("avg_dl_jitter", 1000),
        ("max_ul_jitter", 5000), ("max_dl_jitter", 5000), ("min_ul_jitter", 100), ("min_dl_jitter", 100),
    ]
] + [(f"pkt_num_{d}_stg{i}", B, num(10_000, 0.05)) for d in ("ul", "dl") for i in range(1, 5)] + [
    (c, B, num(n, 0.05)) for c, n in [
        ("ul_datatrans_segnum", 1000), ("dl_datatrans_segnum", 1000),
        ("avg_ul_trans_delay", 5000), ("avg_dl_trans_delay", 5000),
        ("total_tcp_rtt", 100_000), ("total_tcp_rtt_step1", 100_000), ("encrypted_model_flag", 2),
        ("first_ssl_ul_continuous_trans_delay", 5000), ("first_ssl_dl_continuous_trans_delay", 5000),
        ("get_fst_flag", 2), ("get_fst_failed_code", 50), ("get_fst_delay_msec", 10_000),
        ("anchor_cell", 100_000), ("s_nssai_sst", 4),
    ]
] + [
    ("s_nssai_sd", V, "substr(to_hex(to_big_endian_32(random(16777216))), 3)"),
    ("mme_sig_ip", V, ip()),
    ("tcp_setup_rst_times", B, num(10)),
    ("record_num", B, num(100)),
] + [(f"ott_trans_type{i}_throughput", B, num(10_000_000, 0.1)) for i in range(1, 9)] + [
    (f"ott_trans_type{i}_{k}", B, num(n, 0.1)) for i in (0, 1) for k, n in (("req_num", 100), ("succ_num", 100), ("delay", 10_000))
] + [
    ("signaling_use_flag", B, num(2)),
    ("sub_prot_type", B, num(1000)),
    ("enodeb_id", B, num(1_048_576)),
    ("record_type", B, num(5)),
    ("load_time", B, "{hour_epoch} + 3600 + random(1800)"),
]
PARTITION_COLS = ["year", "month", "day", "hour"]


def fq(a):
    return f"{a.catalog}.{a.schema}"


def ddl(a):
    fqn = fq(a)
    loc = f" WITH (location = '{a.location}')" if a.location else ""
    out = [f"CREATE SCHEMA IF NOT EXISTS {fqn}{loc}"]
    seq = "FROM UNNEST(sequence(1, {n})) AS t(i)"
    out += [
        f"CREATE TABLE IF NOT EXISTS {fqn}.b_lookup_prot_category AS SELECT cast(i AS bigint) AS protocol_category_id, concat('PROTO_CAT_', cast(i AS varchar)) AS protocol "
        + seq.format(n=N_PROT_CATEGORY),
        f"CREATE TABLE IF NOT EXISTS {fqn}.b_lookup_prot_type AS SELECT cast(i AS bigint) AS prot_type, concat('PROT_TYPE_', cast(i AS varchar)) AS prot_type_name "
        + seq.format(n=N_PROT_TYPE),
        f"CREATE TABLE IF NOT EXISTS {fqn}.b_lookup_application_group AS SELECT concat('GRP_', cast(i AS varchar)) AS application_group, cast(i AS bigint) AS application_group_id "
        + seq.format(n=N_APP_GROUP),
        f"CREATE TABLE IF NOT EXISTS {fqn}.b_lookup_application AS SELECT cast(i AS bigint) AS application_id, concat('APP_', cast(i AS varchar)) AS application, "
        f"concat('GRP_', cast(1 + (i % {N_APP_GROUP}) AS varchar)) AS application_group " + seq.format(n=N_APPLICATION),
        # device table can be > 10000 rows -> cross join two sequences
        f"CREATE TABLE IF NOT EXISTS {fqn}.b_lookup_device_info AS SELECT cast({TAC_BASE} + (i - 1) * 1000 + (j - 1) AS bigint) AS device_tac_code, "
        f"concat('MODEL_', cast((i - 1) * 1000 + j AS varchar)) AS device_model "
        f"FROM UNNEST(sequence(1, {math.ceil(a.devices / 1000)})) AS t(i) CROSS JOIN UNNEST(sequence(1, 1000)) AS u(j) "
        f"WHERE (i - 1) * 1000 + (j - 1) < {a.devices}",
    ]
    cols = ",\n  ".join(f"{n} {t}" for n, t, _ in COLUMNS) + ",\n  " + ",\n  ".join(f"{p} integer" for p in PARTITION_COLS)
    if a.connector == "iceberg":
        props = f"format = '{a.format}', partitioning = ARRAY['year', 'month', 'day', 'hour']"
    else:
        props = f"format = '{a.format}', partitioned_by = ARRAY['year', 'month', 'day', 'hour']"
    out.append(f"CREATE TABLE IF NOT EXISTS {fqn}.b_detail_ufdr_other_1 (\n  {cols}\n) WITH ({props})")
    return out


def driver_clause(a, rows):
    if a.row_source == "tpch":
        # customer.custkey is contiguous 1..150000*sf; tpch splits run on all workers -> parallel generation
        sf = max(1, math.ceil(rows / 150000))
        return f"FROM {a.tpch_catalog}.sf{sf}.customer WHERE custkey <= {rows}"
    # portable but runs the source on a single worker
    x = min(10000, rows)
    y = math.ceil(rows / x)
    return (f"FROM UNNEST(sequence(1, {x})) AS t(i) CROSS JOIN UNNEST(sequence(1, {y})) AS u(j) "
            f"WHERE (j - 1) * {x} + i <= {rows}")


def insert_sql(a, ts):
    hour_epoch = int(ts.replace(tzinfo=dt.timezone.utc).timestamp())
    exprs = []
    for n, t, e in COLUMNS:
        e = e.format(hour_epoch=hour_epoch, devices=a.devices)
        exprs.append(f"cast({e} AS {t})")
    exprs += [str(ts.year), str(ts.month), str(ts.day), str(ts.hour)]
    names = ", ".join([n for n, _, _ in COLUMNS] + PARTITION_COLS)
    return (f"INSERT INTO {fq(a)}.b_detail_ufdr_other_1 ({names})\nSELECT\n  "
            + ",\n  ".join(exprs) + "\n" + driver_clause(a, a.rows_per_hour))


def hours(a):
    start = dt.datetime.strptime(a.start, "%Y-%m-%d")
    n = a.hours if a.hours else a.days * 24
    return [start + dt.timedelta(hours=h) for h in range(n)]


def connect(a):
    import trino
    kw = dict(host=a.host, port=a.port, user=a.user, catalog=a.catalog, schema=a.schema)
    pw = a.password or os.environ.get("TRINO_PASSWORD")
    if a.ask_password and not pw:
        pw = a.password = getpass.getpass("Trino password: ")
    if pw:
        kw.update(http_scheme="https", auth=trino.auth.BasicAuthentication(a.user, pw))
    elif a.https:
        kw.update(http_scheme="https")
    if a.insecure:
        kw["verify"] = False
    return trino.dbapi.connect(**kw)


def run(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


def existing_partitions(a, conn):
    t = f'{fq(a)}."b_detail_ufdr_other_1$partitions"'
    cols = ("partition.year, partition.month, partition.day, partition.hour" if a.connector == "iceberg"
            else "year, month, day, hour")
    try:
        rows = run(conn, f"SELECT {cols} FROM {t}")
    except Exception:
        return set()
    return {tuple(r) for r in rows}


def partition_bytes(a, conn, ts):
    t = f"{fq(a)}.b_detail_ufdr_other_1"
    if a.connector == "iceberg":
        sql = (f'SELECT sum(file_size_in_bytes), sum(record_count) FROM {a.catalog}.{a.schema}."b_detail_ufdr_other_1$files" '
               f"WHERE partition.year = {ts.year} AND partition.month = {ts.month} AND partition.day = {ts.day} AND partition.hour = {ts.hour}")
    else:
        sql = (f'SELECT sum(sz), NULL FROM (SELECT DISTINCT "$path", "$file_size" AS sz FROM {t} '
               f"WHERE year = {ts.year} AND month = {ts.month} AND day = {ts.day} AND hour = {ts.hour})")
    return run(conn, sql)[0]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", default="localhost")
    p.add_argument("--port", type=int, default=443)
    p.add_argument("--user", default=os.environ.get("TRINO_USER", getpass.getuser()))
    p.add_argument("--password", help="or set TRINO_PASSWORD, or use --ask-password")
    p.add_argument("--ask-password", action="store_true")
    p.add_argument("--https", action="store_true", help="https without password")
    p.add_argument("--insecure", action="store_true", help="skip TLS verification (lab only)")
    p.add_argument("--catalog", required=True, help="catalog on your object store, e.g. iceberg / hive")
    p.add_argument("--schema", default="benchmark")
    p.add_argument("--location", help="schema location, e.g. s3://bench-bucket/benchmark (optional)")
    p.add_argument("--connector", choices=["iceberg", "hive"], default="iceberg")
    p.add_argument("--format", choices=["PARQUET", "ORC"], default="PARQUET")
    p.add_argument("--start", default="2027-06-01", help="first day (YYYY-MM-DD)")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--days", type=int, default=61, help="days to load (customer set: 61)")
    g.add_argument("--hours", type=int, help="load only this many hours (calibration)")
    p.add_argument("--rows-per-hour", type=int, default=2_000_000)
    p.add_argument("--devices", type=int, default=100_000, help="rows in b_lookup_device_info")
    p.add_argument("--row-source", choices=["tpch", "unnest"], default="tpch",
                   help="tpch = parallel (needs a tpch catalog); unnest = portable, single worker")
    p.add_argument("--tpch-catalog", default="tpch")
    p.add_argument("--parallel", type=int, default=2, help="concurrent hourly INSERTs")
    p.add_argument("--calibrate", action="store_true", help="after loading, print bytes/row and rows/hour for target GiB/hour")
    p.add_argument("--target-gib-per-hour", type=float, default=8.0, help="customer data: ~8 GiB/hour")
    p.add_argument("--analyze", action="store_true", help="run ANALYZE after load (collects table statistics)")
    p.add_argument("--analyze-only", action="store_true")
    p.add_argument("--print-sql", action="store_true", help="print SQL only, do not connect")
    a = p.parse_args()
    if a.hours:
        a.days = None

    if a.print_sql:
        for s in ddl(a):
            print(s + ";\n")
        for ts in hours(a)[:2]:
            print(insert_sql(a, ts) + ";\n")
        print(f"-- ... one INSERT per hour, {len(hours(a))} hours in total")
        return

    conn = connect(a)
    if not a.analyze_only:
        for s in ddl(a):
            print("DDL:", s.splitlines()[0][:110])
            run(conn, s)
        done = existing_partitions(a, conn)
        todo = [ts for ts in hours(a) if (ts.year, ts.month, ts.day, ts.hour) not in done]
        print(f"{len(todo)} hourly partitions to load ({len(hours(a)) - len(todo)} already present), "
              f"{a.rows_per_hour:,} rows each, parallel={a.parallel}")

        def load(ts):
            t0 = time.time()
            run(connect(a), insert_sql(a, ts))
            return ts, time.time() - t0

        t_all = time.time()
        with cf.ThreadPoolExecutor(max_workers=a.parallel) as ex:
            for i, (ts, sec) in enumerate(ex.map(load, todo), 1):
                print(f"[{i}/{len(todo)}] {ts:%Y-%m-%d %H}:00 loaded in {sec:,.0f}s", flush=True)
        print(f"load finished in {time.time() - t_all:,.0f}s")

    if a.calibrate:
        ts = hours(a)[0]
        size, recs = partition_bytes(a, conn, ts)
        size = size or 0
        recs = recs or a.rows_per_hour
        gib = size / 2**30
        bpr = size / recs if recs else 0
        need = int(a.target_gib_per_hour * 2**30 / bpr) if bpr else 0
        print(f"\nCalibration for {ts:%Y-%m-%d %H}:00 -> {gib:.2f} GiB, {recs:,} rows, {bpr:,.0f} bytes/row")
        print(f"For {a.target_gib_per_hour} GiB/hour use --rows-per-hour {need:,}")
        print(f"Full customer range (61 days) at that size ~ {a.target_gib_per_hour * 61 * 24 / 1024:.1f} TiB")

    if a.analyze or a.analyze_only:
        for t in ["b_lookup_prot_category", "b_lookup_prot_type", "b_lookup_application",
                  "b_lookup_application_group", "b_lookup_device_info", "b_detail_ufdr_other_1"]:
            print("ANALYZE", t)
            run(conn, f"ANALYZE {fq(a)}.{t}")


if __name__ == "__main__":
    sys.exit(main())
