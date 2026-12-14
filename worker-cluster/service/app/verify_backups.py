"""Nightly backup check: restore a sample of tenants from S3 and run PRAGMA integrity_check.

    python -m app.verify_backups

Runs as a scheduled ECS task in the worker VPC (infra/worker_cluster/backup_verifier.py), or on
demand with the RunBackupVerifier command the stack outputs. For each sampled tenant it
restores the newest generation to a temp file, runs the full integrity_check, and prints one
CloudWatch Embedded Metric Format line (namespace mtdb/backups):

    RestoreSeconds     how long the restore took (the restore part of RTO)
    DatabaseBytes      size of the restored database
    BackupAgeSeconds   time since the generation was last uploaded to (high = idle tenant,
                       or replication stopped)
    VerifyFailed       1 if the restore or integrity_check failed

Exits 1 if any tenant failed, so the task shows as failed too. Environment:

    TENANT_BUCKET_NAME     required
    TENANT_BUCKET_REGION   optional, defaults to AWS_REGION
    VERIFY_SAMPLE_SIZE     tenants picked at random (default 5)
    VERIFY_ALWAYS          comma-separated tenants always checked, e.g. a canary
"""

import datetime
import json
import os
import random
import sqlite3
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import boto3

from app.replication import (
    RestoreFailed,
    generation_span,
    list_generations,
    list_tenants,
    restore_generation,
)

NAMESPACE = "mtdb/backups"
METRICS = [
    {"Name": "RestoreSeconds", "Unit": "Seconds"},
    {"Name": "DatabaseBytes", "Unit": "Bytes"},
    {"Name": "BackupAgeSeconds", "Unit": "Seconds"},
    {"Name": "VerifyFailed", "Unit": "Count"},
]


def pick_sample(tenants: list[str], size: int, always: list[str], rng: random.Random) -> list[str]:
    fixed = [t for t in always if t in tenants]
    rest = [t for t in tenants if t not in fixed]
    return fixed + rng.sample(rest, min(size, len(rest)))


def verify_tenant(
    tenant_id: str,
    *,
    bucket: str,
    region: str | None,
    s3: Any,
    work_dir: Path,
    run: Callable[..., subprocess.CompletedProcess],
    binary: str,
    now: datetime.datetime,
) -> dict:
    result: dict = {"tenant_id": tenant_id, "VerifyFailed": 0}
    try:
        generations = list_generations(s3, bucket, tenant_id)
        if not generations:
            raise RestoreFailed("no generations")
        generation = generations[-1]
        result["generation"] = generation
        _, last_upload = generation_span(s3, bucket, tenant_id, generation)
        result["BackupAgeSeconds"] = round((now - last_upload).total_seconds(), 1)

        dest = work_dir / f"{tenant_id}.db"
        started = time.monotonic()
        restore_generation(
            tenant_id=tenant_id, generation=generation, dest=dest, bucket=bucket,
            region=region, config_dir=work_dir, binary=binary, run=run,
        )
        result["RestoreSeconds"] = round(time.monotonic() - started, 3)
        result["DatabaseBytes"] = dest.stat().st_size

        conn = sqlite3.connect(f"{dest.resolve().as_uri()}?mode=ro", uri=True)
        try:
            rows = [r[0] for r in conn.execute("PRAGMA integrity_check").fetchall()]
        finally:
            conn.close()
        result["integrity_check"] = rows[0] if rows == ["ok"] else rows[:10]
        if rows != ["ok"]:
            raise RestoreFailed(f"integrity_check: {rows[:10]}")
        dest.unlink()
    except Exception as exc:
        result["VerifyFailed"] = 1
        result["error"] = str(exc)[:500]
    return result


def emf_line(result: dict, timestamp_ms: int) -> str:
    """One CloudWatch Embedded Metric Format record: metrics without dimensions (one series
    for all tenants), tenant_id and the rest as searchable properties."""
    present = [m for m in METRICS if m["Name"] in result]
    return json.dumps({
        "_aws": {
            "Timestamp": timestamp_ms,
            "CloudWatchMetrics": [{"Namespace": NAMESPACE, "Dimensions": [[]], "Metrics": present}],
        },
        **result,
    }, default=str)


def verify(
    *,
    bucket: str,
    region: str | None,
    sample_size: int,
    always: list[str],
    s3: Any,
    run: Callable[..., subprocess.CompletedProcess] = subprocess.run,
    binary: str = "litestream",
    rng: random.Random | None = None,
    now: Callable[[], datetime.datetime] = lambda: datetime.datetime.now(datetime.timezone.utc),
    out: Callable[[str], None] = print,
) -> list[dict]:
    tenants = list_tenants(s3, bucket)
    sample = pick_sample(tenants, sample_size, always, rng or random.Random())
    results = []
    with tempfile.TemporaryDirectory() as work:
        for tenant_id in sample:
            result = verify_tenant(
                tenant_id, bucket=bucket, region=region, s3=s3, work_dir=Path(work),
                run=run, binary=binary, now=now(),
            )
            out(emf_line(result, int(time.time() * 1000)))
            results.append(result)
    failed = [r["tenant_id"] for r in results if r["VerifyFailed"]]
    out(json.dumps({"summary": True, "tenants_total": len(tenants), "checked": len(results),
                    "failed": failed}))
    return results


def main() -> int:
    bucket = os.environ.get("TENANT_BUCKET_NAME")
    if not bucket:
        print("TENANT_BUCKET_NAME is not set", file=sys.stderr)
        return 2
    region = os.environ.get("TENANT_BUCKET_REGION") or os.environ.get("AWS_REGION")
    always = [t for t in os.environ.get("VERIFY_ALWAYS", "").split(",") if t]
    results = verify(
        bucket=bucket,
        region=region,
        sample_size=int(os.environ.get("VERIFY_SAMPLE_SIZE", "5")),
        always=always,
        s3=boto3.client("s3", region_name=region),
        binary=os.environ.get("LITESTREAM_BIN", "litestream"),
    )
    return 1 if any(r["VerifyFailed"] for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
