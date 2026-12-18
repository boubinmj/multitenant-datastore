"""CP-11 step: plan a schema migration rollout (the first state of `mtdb-dev-migrate-tenants`).

1. Puts the migration in the tenant bucket at `migrations/v{n}/up.sql`, or checks that it is
   already there. A version is immutable once uploaded: the same SQL again is fine (a re-run, or
   a retry of one tenant), different SQL for an existing version is refused (MigrationConflict),
   because some tenants may already have run the old text. The upload is create-only
   (`IfNoneMatch="*"`), so two runs racing on a new version cannot both write it.
2. Picks the tenants to migrate: every ACTIVE or SUSPENDED tenant whose `schema_ver` is exactly
   `version - 1`, or only the ones named in `tenants` (to retry one tenant or one wave, as the
   migrations-dlq runbook in docs/interfaces/work-queues.md asks). Tenants already at `version`
   or past it, tenants further behind (an earlier migration is missing: the worker would refuse
   with a version gap), and tenants in any other status are reported under `skipped`.
3. Splits them into waves: the canary wave first (the tenants named in `canary`, or the first
   `canary_count` by tenant id), then waves of `wave_size`. If `canary` names tenants and none
   of them can be migrated while others can, the run fails (CanaryNotEligible) instead of
   silently starting without a canary wave. A wave may have at most `max_failures` failed
   tenants before the rollout halts: always 0 for the canary wave,
   floor(size * failure_threshold_pct / 100) for the others.

Input (the execution input; only `version` is required):
    {"version": 3, "sql": "alter table notes add column tag text",
     "tenants": ["acme"], "canary": ["acme"], "canary_count": 1,
     "wave_size": 10, "failure_threshold_pct": 0}
Output:
    {"version": 3, "sql_key": "migrations/v3/up.sql", "uploaded": true, "tenant_count": 12,
     "waves": [{"wave": 0, "canary": true, "tenants": ["acme"], "max_failures": 0}, ...],
     "skipped": [{"tenant_id": "globex", "schema_ver": 3, "reason": "already_at_version"}]}

Environment:
    TENANTS_TABLE_NAME   mtdb-dev-tenants (with its ByStatus index)
    TENANT_BUCKET_NAME   the worker cluster's tenant data bucket
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# storage_layout.MIGRATIONS_PREFIX in the worker cluster (checked by tests/test_migrate_lambdas.py).
MIGRATIONS_PREFIX = "migrations/"
# The worker refuses a bigger up.sql (worker-cluster/service/app/migrations.py MAX_SQL_BYTES).
MAX_SQL_BYTES = 1024 * 1024
STATUS_INDEX_NAME = "ByStatus"
# The worker refuses DELETING / DELETED tenants; PROVISIONING ones have no file yet.
MIGRATABLE_STATUSES = ("ACTIVE", "SUSPENDED")
# The inner Map of a wave runs this many tenants at once (migration_workflow.py).
MAX_WAVE_SIZE = 40
DEFAULT_WAVE_SIZE = 10
DEFAULT_CANARY_COUNT = 1
TENANT_ID = re.compile(r"[a-z0-9][a-z0-9-]{2,39}")

# Skip reasons in the output.
ALREADY_AT_VERSION = "already_at_version"
VERSION_GAP = "version_gap"
NOT_MIGRATABLE = "status_not_migratable"
NOT_FOUND = "not_found"

# put_object with IfNoneMatch="*" when the key exists (412), or while a concurrent conditional
# write to it is still in flight (409).
UPLOAD_RACE_CODES = ("PreconditionFailed", "ConditionalRequestConflict", "412", "409")

s3: Any = None  # built on first use; tests swap in their own
ddb: Any = None


class InvalidInput(Exception):
    """The execution input is wrong. Not retried."""


class MigrationConflict(Exception):
    """migrations/v{n}/up.sql already exists with different SQL. Not retried."""


class MigrationNotFound(Exception):
    """No `sql` in the input and nothing uploaded for this version yet. Not retried."""


class UploadInProgress(Exception):
    """Another run is writing the same version's up.sql right now. Retried by the workflow."""


class CanaryNotEligible(Exception):
    """None of the named canary tenants can be migrated, but other tenants can. Not retried:
    starting with a regular wave would allow failures the canary wave never does."""


def _s3() -> Any:
    global s3
    if s3 is None:
        s3 = boto3.client("s3")
    return s3


def _ddb() -> Any:
    global ddb
    if ddb is None:
        ddb = boto3.client("dynamodb")
    return ddb


def sql_key(version: int) -> str:
    return f"{MIGRATIONS_PREFIX}v{version}/up.sql"


# ---- input --------------------------------------------------------------------------------


def _int(event: dict, name: str, default: int | None, low: int, high: int) -> int:
    value = event.get(name, default)
    if value is None:
        raise InvalidInput(f"{name} is required")
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise InvalidInput(f"{name} must be an integer from {low} to {high}, got {value!r}")
    return value


def _ids(event: dict, name: str) -> list[str] | None:
    value = event.get(name)
    if value is None:
        return None
    if not isinstance(value, list) or not value:
        raise InvalidInput(f"{name} must be a non-empty list of tenant ids")
    bad = [t for t in value if not isinstance(t, str) or not TENANT_ID.fullmatch(t)]
    if bad:
        raise InvalidInput(f"invalid tenant ids in {name}: {bad[:5]!r}")
    return sorted(set(value))


def parse(event: dict) -> dict:
    sql = event.get("sql")
    if sql is not None:
        if not isinstance(sql, str) or not sql.strip():
            raise InvalidInput("sql must be a non-empty string")
        if len(sql.encode()) > MAX_SQL_BYTES:
            raise InvalidInput(f"sql is over {MAX_SQL_BYTES} bytes")
    return {
        "version": _int(event, "version", None, 1, 1_000_000),
        "sql": sql,
        "tenants": _ids(event, "tenants"),
        "canary": _ids(event, "canary"),
        "canary_count": _int(event, "canary_count", DEFAULT_CANARY_COUNT, 0, MAX_WAVE_SIZE),
        "wave_size": _int(event, "wave_size", DEFAULT_WAVE_SIZE, 1, MAX_WAVE_SIZE),
        "failure_threshold_pct": _int(event, "failure_threshold_pct", 0, 0, 100),
    }


# ---- up.sql -------------------------------------------------------------------------------


def _existing_sql(bucket: str, key: str) -> bytes | None:
    try:
        return _s3().get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise


def ensure_sql(bucket: str, version: int, sql: str | None) -> bool:
    """Make sure migrations/v{version}/up.sql holds the migration. True if this call uploaded it."""
    key = sql_key(version)
    existing = _existing_sql(bucket, key)
    if sql is None:
        if existing is None:
            raise MigrationNotFound(f"s3://{bucket}/{key} does not exist and no sql was given")
        return False
    body = sql.encode()
    if existing is None:
        # Create-only (S3 conditional write): of two runs uploading the same version at once,
        # exactly one write lands; the other gets 412 and compares against the winner's bytes.
        try:
            _s3().put_object(
                Bucket=bucket, Key=key, Body=body, ContentType="application/sql", IfNoneMatch="*"
            )
            return True
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code not in UPLOAD_RACE_CODES:
                raise
        existing = _existing_sql(bucket, key)
        if existing is None:  # 409: the other write had not finished; let the workflow retry
            raise UploadInProgress(f"another upload of s3://{bucket}/{key} is in progress")
    if existing != body:
        raise MigrationConflict(
            f"s3://{bucket}/{key} already holds different SQL "
            f"(sha256 {hashlib.sha256(existing).hexdigest()[:12]}, "
            f"given {hashlib.sha256(body).hexdigest()[:12]}). "
            f"Use a new version instead of changing v{version}."
        )
    return False


# ---- tenants ------------------------------------------------------------------------------


def _schema_ver(item: dict) -> int:
    return int(item.get("schema_ver", {}).get("N", "0"))


def _by_status(table: str, status: str) -> list[dict]:
    items: list[dict] = []
    kwargs = {
        "TableName": table,
        "IndexName": STATUS_INDEX_NAME,
        "KeyConditionExpression": "#s = :s",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": {":s": {"S": status}},
    }
    while True:
        page = _ddb().query(**kwargs)
        items.extend(page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def _named(table: str, tenant_ids: list[str]) -> tuple[list[dict], list[str]]:
    """Rows for the named tenants (consistent reads), and the ids that have no row."""
    found: dict[str, dict] = {}
    for tenant_id in tenant_ids:
        item = _ddb().get_item(
            TableName=table, Key={"tenant_id": {"S": tenant_id}}, ConsistentRead=True
        ).get("Item")
        if item:
            found[tenant_id] = item
    return list(found.values()), [t for t in tenant_ids if t not in found]


def select_tenants(table: str, version: int, named: list[str] | None) -> tuple[list[str], list]:
    """(tenant ids to migrate, skipped entries)."""
    skipped: list[dict] = []
    if named is None:
        rows = [item for status in MIGRATABLE_STATUSES for item in _by_status(table, status)]
    else:
        rows, missing = _named(table, named)
        skipped += [{"tenant_id": t, "reason": NOT_FOUND} for t in missing]

    todo = []
    for item in rows:
        tenant_id = item["tenant_id"]["S"]
        status = item.get("status", {}).get("S")
        ver = _schema_ver(item)
        if status not in MIGRATABLE_STATUSES:
            skipped.append({"tenant_id": tenant_id, "status": status, "reason": NOT_MIGRATABLE})
        elif ver >= version:
            skipped.append({"tenant_id": tenant_id, "schema_ver": ver,
                            "reason": ALREADY_AT_VERSION})
        elif ver < version - 1:
            skipped.append({"tenant_id": tenant_id, "schema_ver": ver, "reason": VERSION_GAP})
        else:
            todo.append(tenant_id)
    return sorted(todo), sorted(skipped, key=lambda s: s["tenant_id"])


def plan_waves(
    tenant_ids: list[str],
    *,
    canary: list[str] | None,
    canary_count: int,
    wave_size: int,
    failure_threshold_pct: int,
) -> list[dict]:
    if canary is not None:
        canaries = [t for t in tenant_ids if t in set(canary)]
        if not canaries and tenant_ids:
            raise CanaryNotEligible(
                f"none of the canary tenants {canary[:10]!r} is ACTIVE or SUSPENDED at the "
                f"previous version (or in `tenants`), but {len(tenant_ids)} other tenants are: "
                "fix the canary list, or leave it out to use canary_count"
            )
    else:
        canaries = tenant_ids[:canary_count]
    rest = [t for t in tenant_ids if t not in set(canaries)]

    waves = []
    if canaries:
        # More canaries than one wave can hold would not fit the inner Map: split them too.
        for i in range(0, len(canaries), MAX_WAVE_SIZE):
            waves.append({"canary": True, "tenants": canaries[i:i + MAX_WAVE_SIZE],
                          "max_failures": 0})
    for i in range(0, len(rest), wave_size):
        chunk = rest[i:i + wave_size]
        waves.append({"canary": False, "tenants": chunk,
                      "max_failures": len(chunk) * failure_threshold_pct // 100})
    return [{"wave": n, **w} for n, w in enumerate(waves)]


def lambda_handler(event: dict, context: Any = None) -> dict:
    args = parse(event if isinstance(event, dict) else {})
    version = args["version"]
    bucket = os.environ["TENANT_BUCKET_NAME"]
    table = os.environ["TENANTS_TABLE_NAME"]

    uploaded = ensure_sql(bucket, version, args["sql"])
    todo, skipped = select_tenants(table, version, args["tenants"])
    waves = plan_waves(
        todo,
        canary=args["canary"],
        canary_count=args["canary_count"],
        wave_size=args["wave_size"],
        failure_threshold_pct=args["failure_threshold_pct"],
    )
    result = {
        "version": version,
        "sql_key": sql_key(version),
        "uploaded": uploaded,
        "tenant_count": len(todo),
        "waves": waves,
        "skipped": skipped,
    }
    logger.info(json.dumps({**result, "waves": len(waves)}))
    return result
