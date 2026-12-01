#!/usr/bin/env python3
"""Raw ObjectScale read throughput, outside Trino: parallel full-object GETs of the benchmark's Parquet files.

Compare the GiB/s here with the GiB/s Trino reaches (analyze_jtl.py) to see whether storage or compute is the limit.
Credentials: AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from the environment.

  python tools/s3_read_test.py --endpoint http://<objectscale>:9020 --bucket js-demo \
      --prefix perf-bench/benchmark_reduced/ --objects 400 --procs "16 64 128"
"""
import argparse, concurrent.futures as cf, os, random, time
import boto3
from botocore.config import Config

def client(endpoint):
    return boto3.client("s3", endpoint_url=endpoint, config=Config(retries={"max_attempts": 3}, s3={"addressing_style": "path"}))

def read_one(args):
    endpoint, bucket, key = args
    body = client(endpoint).get_object(Bucket=bucket, Key=key)["Body"]
    n = 0
    for chunk in iter(lambda: body.read(8 << 20), b""):
        n += len(chunk)
    return n

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--endpoint", required=True)
    p.add_argument("--bucket", default="js-demo")
    p.add_argument("--prefix", default="perf-bench/benchmark_reduced/")
    p.add_argument("--objects", type=int, default=400, help="objects read per step")
    p.add_argument("--procs", default="16 64 128", help="parallel readers per step")
    p.add_argument("--seed", type=int, default=1)
    a = p.parse_args()
    s3 = client(a.endpoint)
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=a.bucket, Prefix=a.prefix):
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".parquet") and "/data/" in o["Key"]]
    print(f"{len(keys):,} data files under s3://{a.bucket}/{a.prefix}")
    rnd = random.Random(a.seed)
    for procs in map(int, a.procs.split()):
        sample = rnd.sample(keys, min(a.objects, len(keys)))   # fresh files per step, avoids cache hits
        t0 = time.time()
        with cf.ProcessPoolExecutor(procs) as ex:
            total = sum(ex.map(read_one, [(a.endpoint, a.bucket, k) for k in sample]))
        sec = time.time() - t0
        print(f"procs={procs:4d} objects={len(sample)} read={total / 2**30:,.1f} GiB in {sec:,.1f}s "
              f"-> {total / 2**30 / sec:,.2f} GiB/s", flush=True)

if __name__ == "__main__":
    main()
