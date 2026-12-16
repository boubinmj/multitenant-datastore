"""CL-13: measure RPO, the time from an acknowledged write to its upload to S3.

A write that has been acknowledged but not yet uploaded is what a crashed worker loses, so the
upload lag after each write is the RPO. For each of --writes rows: insert one row through the
edge API (SDK), then poll the tenant's current generation in S3 until a new object appears.

    PYTHONPATH=sdk python worker-cluster/scripts/rpo_probe.py --bucket <TenantBucketName> --tenant acme
    (or: make cluster-rpo BUCKET=... TENANT=acme)

Needs MTDS_API_URL, MTDS_USERNAME, MTDS_PASSWORD for a user of that tenant, and AWS credentials
that can list the bucket. Use a tenant nobody else is writing to: any other write also makes
Litestream upload, which would make the lag look shorter. Litestream compaction can do the same
now and then; the max and p95 are the numbers to report.

Writes go to a table `rpo_probe` (created if missing) in the tenant's database.
"""

import argparse
import os
import statistics
import sys
import time

import boto3
from mtds import Client

TENANTS_PREFIX = "tenants/"


def latest_generation_prefix(s3, bucket: str, tenant_id: str) -> str:
    prefix = f"{TENANTS_PREFIX}{tenant_id}/"
    gens = []
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, Delimiter="/"
    ):
        for common in page.get("CommonPrefixes", []):
            name = common["Prefix"][len(prefix):].rstrip("/")
            if name.startswith("gen-") and name[4:].isdigit():
                gens.append(int(name[4:]))
    if not gens:
        sys.exit(f"no backups for {tenant_id} in s3://{bucket}: is replication running?")
    return f"{prefix}gen-{max(gens)}/"


def keys(s3, bucket: str, prefix: str) -> set[str]:
    found = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        found.update(obj["Key"] for obj in page.get("Contents", []))
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--tenant", required=True, help="the tenant the login belongs to")
    parser.add_argument("--writes", type=int, default=30)
    parser.add_argument("--gap", type=float, default=3.0, help="seconds between writes")
    parser.add_argument("--timeout", type=float, default=30.0, help="give up on one write after")
    parser.add_argument("--poll", type=float, default=0.1, help="seconds between S3 listings")
    args = parser.parse_args()

    db = Client.from_password(
        os.environ["MTDS_API_URL"], os.environ["MTDS_USERNAME"], os.environ["MTDS_PASSWORD"]
    )
    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-2"))
    db.execute("CREATE TABLE IF NOT EXISTS rpo_probe (seq INTEGER PRIMARY KEY, written_at REAL)")
    prefix = latest_generation_prefix(s3, args.bucket, args.tenant)
    time.sleep(args.gap)  # let the CREATE TABLE upload first
    seen = keys(s3, args.bucket, prefix)
    print(f"watching s3://{args.bucket}/{prefix} ({len(seen)} objects)")

    lags: list[float] = []
    missed = 0
    for i in range(args.writes):
        db.execute("INSERT INTO rpo_probe VALUES (?, ?)", [time.time_ns(), time.time()])
        acked = time.monotonic()
        while True:
            now = keys(s3, args.bucket, prefix)
            if now - seen:
                lag = time.monotonic() - acked
                lags.append(lag)
                print(f"write {i + 1}: in S3 after {lag:.2f} s")
                seen = now
                break
            if time.monotonic() - acked > args.timeout:
                missed += 1
                print(f"write {i + 1}: not in S3 after {args.timeout:.0f} s")
                seen = now
                break
            time.sleep(args.poll)
        time.sleep(args.gap)

    if not lags:
        print("no write reached S3: check the worker log for Litestream errors")
        return 1
    ordered = sorted(lags)
    p95 = ordered[max(0, round(0.95 * len(ordered)) - 1)]
    print(
        f"\nRPO over {len(lags)} writes: p50 {statistics.median(lags):.2f} s, "
        f"p95 {p95:.2f} s, max {max(lags):.2f} s (poll granularity {args.poll} s)"
        + (f"; {missed} writes timed out" if missed else "")
    )
    return 0 if not missed else 1


if __name__ == "__main__":
    sys.exit(main())
