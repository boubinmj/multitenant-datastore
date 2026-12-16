"""CP-06 delete step: remove the tenant's backups, everything under `tenants/{tenant_id}/`.

Runs OUTSIDE the worker VPC (S3 API only). The prefix is every generation the tenant ever had
(`gen-{epoch}/`, storage_layout.py in the worker cluster). The bucket is not versioned, so a
DeleteObjects is final.

Lists and deletes in pages of up to 1000 keys until the prefix is empty or the Lambda is close to
its timeout; then it answers `done: false` and the workflow calls it again. Safe to run again: a
second run finds fewer (or no) objects.

Input:  {"tenant_id": "acme-corp"}
Output: {"deleted": 1234, "done": true}

Environment:
    TENANT_BUCKET_NAME   the worker cluster's tenant data bucket
"""

from __future__ import annotations

import json
import logging
import os
import re
from typing import Any

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

TENANT_ID = re.compile(r"[a-z0-9][a-z0-9-]{2,39}")
# storage_layout.TENANTS_PREFIX in the worker cluster (checked by tests/test_delete_lambdas.py).
TENANTS_PREFIX = "tenants/"
PAGE = 1000  # DeleteObjects takes at most 1000 keys
# Stop starting new pages with less than this left before the Lambda's timeout.
STOP_BEFORE_TIMEOUT_MS = 30_000

s3: Any = None  # built on first use; tests swap in their own


class BackupDeleteFailed(Exception):
    """S3 refused to delete some keys (retried by the workflow)."""


class InvalidInput(Exception):
    """Bad tenant_id in the step input (a bug upstream; not retried)."""


def _s3() -> Any:
    global s3
    if s3 is None:
        s3 = boto3.client("s3")
    return s3


def tenant_prefix(tenant_id: str) -> str:
    # The trailing "/" keeps "acme" from matching "acme-corp".
    return f"{TENANTS_PREFIX}{tenant_id}/"


def lambda_handler(event: dict, context: Any = None) -> dict:
    tenant_id = event.get("tenant_id", "")
    if not isinstance(tenant_id, str) or not TENANT_ID.fullmatch(tenant_id):
        raise InvalidInput(f"invalid tenant_id: {tenant_id!r}")
    bucket = os.environ["TENANT_BUCKET_NAME"]
    prefix = tenant_prefix(tenant_id)

    def time_left() -> bool:
        if context is None:
            return True
        return context.get_remaining_time_in_millis() > STOP_BEFORE_TIMEOUT_MS

    deleted = 0
    while True:
        # Always list from the start: what was deleted is gone, so this never skips a key.
        page = _s3().list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=PAGE)
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if not keys:
            done = True
            break
        result = _s3().delete_objects(
            Bucket=bucket, Delete={"Objects": keys, "Quiet": True}
        )
        errors = result.get("Errors") or []
        if errors:
            sample = [(e.get("Key"), e.get("Code")) for e in errors[:5]]
            raise BackupDeleteFailed(f"{len(errors)} keys under {prefix} not deleted: {sample}")
        deleted += len(keys)
        if not time_left():
            done = False
            break

    logger.info(json.dumps({"tenant_id": tenant_id, "bucket": bucket, "prefix": prefix,
                            "deleted": deleted, "done": done}))
    return {"deleted": deleted, "done": done}
