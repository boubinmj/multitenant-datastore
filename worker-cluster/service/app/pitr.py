"""Point-in-time restore of one tenant's backup into a local file. Never touches the live tenant.

    python -m app.pitr acme -o acme.db                               # latest
    python -m app.pitr acme -o acme.db --at 2026-12-14T15:04:05Z     # as of that time
    python -m app.pitr acme --list                                   # generations + time spans

Needs the `litestream` binary (it's in the worker image: `make cluster-pitr`), AWS credentials
that can read tenants/* in the bucket (and decrypt with the tenant's KMS key through S3), and:

    TENANT_BUCKET_NAME     the tenant bucket (WorkerClusterStack output TenantBucketName)
    TENANT_BUCKET_REGION   optional, defaults to AWS_REGION

With --at, the generation is the newest one that had started by then (each owner writes its
own gen-{epoch}, and epochs only go up). How far back you can go depends on how much history
Litestream has kept in that generation; asking for an earlier time than it holds fails.
"""

import argparse
import datetime
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import boto3

from app.replication import RestoreFailed, generation_span, list_generations, restore_generation


def parse_time(value: str) -> datetime.datetime:
    """ISO 8601 / RFC 3339 with a timezone ('Z' or an offset), as UTC."""
    parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"{value!r} has no timezone; add Z for UTC")
    return parsed.astimezone(datetime.timezone.utc)


def pick_generation(starts: dict[int, datetime.datetime], at: datetime.datetime | None) -> int:
    """The newest generation, or with `at` the newest one that had started by then."""
    candidates = [g for g, start in starts.items() if at is None or start <= at]
    if not candidates:
        first = min(starts.values())
        raise RestoreFailed(f"the oldest backup starts at {first.isoformat()}, after {at.isoformat()}")
    return max(candidates)


def run_pitr(
    tenant_id: str,
    output: Path,
    *,
    bucket: str,
    region: str | None,
    at: datetime.datetime | None = None,
    s3: Any,
    run: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    binary: str = "litestream",
) -> int:
    """Restore into `output` (which must not exist). Returns the generation used."""
    if output.exists():
        raise RestoreFailed(f"{output} already exists; pick another -o")
    generations = list_generations(s3, bucket, tenant_id)
    if not generations:
        raise RestoreFailed(f"no backups for {tenant_id} in s3://{bucket}")
    starts = {g: generation_span(s3, bucket, tenant_id, g)[0] for g in generations}
    generation = pick_generation(starts, at)
    with tempfile.TemporaryDirectory() as config_dir:
        restore_generation(
            tenant_id=tenant_id,
            generation=generation,
            dest=output,
            bucket=bucket,
            region=region,
            config_dir=Path(config_dir),
            binary=binary,
            timestamp=at.strftime("%Y-%m-%dT%H:%M:%SZ") if at else None,
            run=run,
        )
    return generation


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.pitr", description=__doc__.split("\n")[0])
    parser.add_argument("tenant_id")
    parser.add_argument("-o", "--output", type=Path, help="file to write (must not exist)")
    parser.add_argument("--at", type=parse_time, help="restore as of this time, e.g. 2026-12-14T15:04:05Z")
    parser.add_argument("--list", action="store_true", help="list generations and exit")
    args = parser.parse_args(argv)

    bucket = os.environ.get("TENANT_BUCKET_NAME")
    if not bucket:
        parser.error("TENANT_BUCKET_NAME is not set")
    region = os.environ.get("TENANT_BUCKET_REGION") or os.environ.get("AWS_REGION")
    s3 = boto3.client("s3", region_name=region)

    if args.list:
        for g in list_generations(s3, bucket, args.tenant_id):
            first, last = generation_span(s3, bucket, args.tenant_id, g)
            print(f"gen-{g}\t{first.isoformat()}\t{last.isoformat()}")
        return 0
    if args.output is None:
        parser.error("-o/--output is required unless --list")

    try:
        generation = run_pitr(
            args.tenant_id, args.output, bucket=bucket, region=region, at=args.at, s3=s3,
            binary=os.environ.get("LITESTREAM_BIN", "litestream"),
        )
    except RestoreFailed as exc:
        print(f"restore failed: {exc}", file=sys.stderr)
        return 1
    when = args.at.isoformat() if args.at else "latest"
    print(f"restored {args.tenant_id} gen-{generation} ({when}) to {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
