#!/usr/bin/env python3
"""Load the benchmark fact table with Spark on Dell DPE instead of Trino INSERTs.

Same schema, value distributions and Iceberg partitioning (year/month/day/hour)
as tools/generate_data.py, written into the same catalog:

  lookups   create the schema + 5 lookup tables through Trino (small CTAS)
  submit    render spark/gen_fact.py and submit it to DPE (Spark writes Parquet)
  register  build Iceberg metadata over the Parquet (pyiceberg add_files, no
            rewrite) and CALL system.register_table in Trino as
            <schema>.b_detail_ufdr_other_1
  render    only write the rendered Spark job (for review)

Env: AIDP_S3_ACCESS_KEY / AIDP_S3_SECRET_KEY, DDAE_USER / DDAE_PASSWORD.
The DPE CLI must already be logged in (dell-data-processing-engine login).
"""
import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import generate_data as gd  # noqa: E402

BUCKET = "js-demo"
S3_ENDPOINT = "http://172.18.11.31:9020"
FACT = "b_detail_ufdr_other_1"


def to_spark(expr, devices):
    """Translate a generate_data.py Trino expression to Spark SQL."""
    e = expr.replace("{hour_epoch}", "hour_epoch").replace("{devices}", str(devices))
    e = re.sub(r"to_hex\(to_big_endian_32\((random\(\d+\))\)\)", r"lpad(hex(\1), 8, '0')", e)
    e = re.sub(r"element_at\(ARRAY\[(.*?)\], 1 \+ random\((\d+)\)\)",
               r"element_at(array(\1), 1 + cast(floor(rand() * \2) AS int))", e)
    e = re.sub(r"random\(cast\((\d+) AS bigint\)\)", r"cast(floor(rand() * \1) AS bigint)", e)
    e = re.sub(r"random\(\)", "rand()", e)
    e = re.sub(r"random\((\d+)\)", r"cast(floor(rand() * \1) AS bigint)", e)
    e = e.replace("AS varchar", "AS string")
    if re.search(r"random\(|ARRAY\[|to_big_endian|varchar", e):
        raise ValueError(f"untranslated Trino syntax in: {e}")
    return e


def spark_columns(devices):
    out = []
    for n, t, e in gd.COLUMNS:
        name = n.strip('"')
        out.append((f"`{name}`", {"bigint": "bigint", "varchar": "string"}[t], to_spark(e, devices)))
    return out


def render(a):
    tmpl = (ROOT / "spark" / "gen_fact.py").read_text()
    path = ROOT / "runs" / "spark" / "gen_fact_rendered.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(tmpl.replace("__COLUMNS__", json.dumps(spark_columns(a.devices), indent=1)))
    return path


def data_prefix(a):
    return f"perf-bench/{a.schema}/spark-data/{FACT}"


def trino_cursor():
    import trino
    import urllib3
    urllib3.disable_warnings()
    u = os.environ["DDAE_USER"]
    return trino.dbapi.connect(host="ddae.lab9bgp.com", port=443, http_scheme="https", user=u,
                               auth=trino.auth.BasicAuthentication(u, os.environ["DDAE_PASSWORD"]),
                               verify=False, request_timeout=600).cursor()


def run(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def cmd_lookups(a):
    ns = argparse.Namespace(catalog=a.catalog, schema=a.schema, location=f"s3://{BUCKET}/perf-bench/{a.schema}",
                            devices=a.devices, connector="iceberg", format="PARQUET")
    cur = trino_cursor()
    for s in gd.ddl(ns)[:-1]:  # schema + lookups; the fact table comes from Spark
        print("DDL:", s.splitlines()[0][:110])
        run(cur, s)


def cmd_render(a):
    print(render(a))


def cmd_submit(a):
    job = render(a)
    if a.rows_per_hour % a.files_per_hour:
        a.rows_per_hour -= a.rows_per_hour % a.files_per_hour
        print(f"rows-per-hour rounded down to {a.rows_per_hour:,} (multiple of files-per-hour)")
    n_hours = a.hours or a.days * 24
    confs = []
    for line in (ROOT / "spark" / "loader.conf").read_text().splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            confs.append(line)
    if a.executors:
        confs.append(f"spark.executor.instances={a.executors}")
    confs += [
        f"spark.bench.out=s3a://{BUCKET}/{data_prefix(a)}",
        f"spark.bench.start={a.start}",
        f"spark.bench.first.hour={a.first_hour}",
        f"spark.bench.hours={n_hours}",
        f"spark.bench.rows.per.hour={a.rows_per_hour}",
        f"spark.bench.files.per.hour={a.files_per_hour}",
        f"spark.bench.hours.per.chunk={a.hours_per_chunk}",
    ]
    secret = [f"spark.hadoop.fs.s3a.access.key={os.environ['AIDP_S3_ACCESS_KEY']}",
              f"spark.hadoop.fs.s3a.secret.key={os.environ['AIDP_S3_SECRET_KEY']}"]
    cmd = [a.dpe_cli, "--insecure", "submit", "--ttl-seconds-after-finished=86400", "--pool", a.pool,
           "--name", a.name or f"perf-gen-{a.schema.replace('_', '-')}"]
    for c in confs + secret:
        cmd += ["-c", c]
    cmd.append(str(job))
    print("submit:", " ".join(x for x in cmd[:-1] if "s3a.access.key" not in x and "s3a.secret.key" not in x), job)
    env = dict(os.environ, JAVA_HOME=a.dpe_java_home)
    r = subprocess.run(cmd, env=env, capture_output=True, text=True)
    for line in (r.stdout + r.stderr).splitlines():
        if "jline" not in line and "WARNING" not in line:
            print(line)
    return r.returncode


def iceberg_schema():
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, LongType, NestedField, StringType
    fields, i = [], 1
    for n, t, _ in gd.COLUMNS:
        fields.append(NestedField(i, n.strip('"'), LongType() if t == "bigint" else StringType(), required=False))
        i += 1
    for p in gd.PARTITION_COLS:
        fields.append(NestedField(i, p, IntegerType(), required=False))
        i += 1
    return Schema(*fields)


def cmd_register(a):
    import boto3
    from pyiceberg.catalog import load_catalog
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import IdentityTransform

    ak, sk = os.environ["AIDP_S3_ACCESS_KEY"], os.environ["AIDP_S3_SECRET_KEY"]
    s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=ak, aws_secret_access_key=sk)
    files, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": data_prefix(a) + "/"}
        if tok:
            kw["ContinuationToken"] = tok
        page = s3.list_objects_v2(**kw)
        # skip Hadoop hidden paths (e.g. .spark-staging-* left by a failed job), as Spark readers do
        files += [f"s3://{BUCKET}/{o['Key']}" for o in page.get("Contents", []) if o["Key"].endswith(".parquet")
                  and not any(part.startswith((".", "_")) for part in o["Key"].split("/"))]
        if not page.get("IsTruncated"):
            break
        tok = page["NextContinuationToken"]
    if not files:
        sys.exit(f"no parquet files under s3://{BUCKET}/{data_prefix(a)}/")
    print(f"{len(files):,} parquet files")

    # new metadata location per build, so the table Trino has registered stays readable until it is replaced
    meta_prefix = f"perf-bench/{a.schema}/{FACT}-meta/{time.strftime('%Y%m%dT%H%M%S')}"
    db = ROOT / "runs" / "spark" / f"iceberg-build-{a.schema}.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    cat = load_catalog("build", type="sql", uri=f"sqlite:///{db}", warehouse=f"s3://{BUCKET}/{meta_prefix}", **{
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO", "s3.endpoint": S3_ENDPOINT,
        "s3.access-key-id": ak, "s3.secret-access-key": sk, "s3.path-style-access": "true"})
    try:
        cat.create_namespace(a.schema)
    except Exception:
        pass
    ident = (a.schema, FACT)
    try:
        cat.drop_table(ident)
    except Exception:
        pass

    schema = iceberg_schema()
    spec = PartitionSpec(*[PartitionField(source_id=schema.find_field(p).field_id, field_id=1000 + i,
                                          transform=IdentityTransform(), name=p)
                           for i, p in enumerate(gd.PARTITION_COLS)])
    tbl = cat.create_table(ident, schema=schema, partition_spec=spec, location=f"s3://{BUCKET}/{meta_prefix}",
                           properties={"format-version": "2", "write.format.default": "parquet",
                                       "write.parquet.compression-codec": "zstd"})
    for i in range(0, len(files), a.batch):
        tbl.add_files(file_paths=files[i:i + a.batch])
        print(f"added {min(i + a.batch, len(files)):,}/{len(files):,} files", flush=True)
    tbl = cat.load_table(ident)
    print("metadata:", tbl.metadata_location)

    cur = trino_cursor()
    run(cur, "SET ROLE sysadmin")
    try:
        run(cur, f"CALL {a.catalog}.system.unregister_table('{a.schema}', '{FACT}')")
    except Exception:
        pass
    run(cur, f"CALL {a.catalog}.system.register_table('{a.schema}', '{FACT}', '{tbl.location()}')")
    r = run(cur, f'SELECT count(*), count(DISTINCT partition) FROM {a.catalog}.{a.schema}."{FACT}$files"')
    n = run(cur, f"SELECT count(*) FROM {a.catalog}.{a.schema}.{FACT}")[0][0]
    print(f"registered {a.catalog}.{a.schema}.{FACT}: {n:,} rows, {r[0][0]:,} files, {r[0][1]:,} partitions")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["lookups", "render", "submit", "register"])
    p.add_argument("--catalog", default="js_financial_ice")
    p.add_argument("--schema", required=True)
    p.add_argument("--devices", type=int, default=100_000)
    p.add_argument("--start", default="2027-06-01")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--days", type=int, default=61)
    g.add_argument("--hours", type=int)
    p.add_argument("--first-hour", type=int, default=0, help="hour offset from --start (resume / split loads)")
    p.add_argument("--rows-per-hour", type=int, default=2_000_000)
    p.add_argument("--files-per-hour", type=int, default=12, help="Trino wrote 12 files/hour on this lab")
    p.add_argument("--hours-per-chunk", type=int, default=24)
    p.add_argument("--executors", type=int)
    p.add_argument("--pool", default="default")
    p.add_argument("--name")
    p.add_argument("--batch", type=int, default=2000, help="files per add_files commit")
    p.add_argument("--dpe-cli", default=os.path.expanduser("~/jirawut/dell-data-processing-engine/bin/dell-data-processing-engine"))
    p.add_argument("--dpe-java-home", default=str(ROOT / ".tools" / "jdk25"))
    a = p.parse_args()
    if a.hours:
        a.days = None
    return {"lookups": cmd_lookups, "render": cmd_render, "submit": cmd_submit, "register": cmd_register}[a.action](a) or 0


if __name__ == "__main__":
    sys.exit(main())
