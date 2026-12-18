"""CP-11 step: judge one wave of a migration rollout, after all its tenants have answered.

Each result comes from the wave's inner Map (migration_workflow.py):
    {"tenant_id": "acme", "ok": true,  "schema_ver": 3}                  worker SendTaskSuccess
    {"tenant_id": "acme", "ok": false, "error": "...", "cause": "..."}    SendTaskFailure, timeout

A tenant counts as migrated only if the worker said so AND its `schema_ver` in the tenants
table is now at least `version`. The worker writes that copy itself before it answers (CL-11);
this step writes it again, forward only and never creating a row, in case that write was lost,
so a finished rollout always leaves `schema_ver` updated per tenant.

The wave halts the rollout when more than `max_failures` tenants failed (0 for the canary
wave: one failed canary stops everything).

Input:  {"version": 3, "wave": {"wave": 1, "canary": false, "tenants": [...], "max_failures": 1},
         "results": [...]}
Output: {"wave": 1, "canary": false, "migrated": ["acme"], "failed": [{...}],
         "max_failures": 1, "halt": false, "summary": "wave 1: 9/10 migrated, 1 failed (max 1)"}

Environment:
    TENANTS_TABLE_NAME   mtdb-dev-tenants
"""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# The cause of a Fail state is capped; keep the summary well under it.
MAX_LISTED = 20

ddb: Any = None


class InvalidInput(Exception):
    """A bug upstream (the state machine passed something else). Not retried."""


def _ddb() -> Any:
    global ddb
    if ddb is None:
        ddb = boto3.client("dynamodb")
    return ddb


def record_schema_ver(table: str, tenant_id: str, version: int) -> str:
    """Move the row's schema_ver forward to `version`. Returns "written", "current" (already
    there or past it) or "missing" (no row)."""
    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        _ddb().update_item(
            TableName=table,
            Key={"tenant_id": {"S": tenant_id}},
            UpdateExpression="SET schema_ver = :v, updated_at = :now",
            ConditionExpression=(
                "attribute_exists(tenant_id) AND "
                "(attribute_not_exists(schema_ver) OR schema_ver < :v)"
            ),
            ExpressionAttributeValues={":v": {"N": str(version)}, ":now": {"S": now}},
        )
        return "written"
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
    item = _ddb().get_item(
        TableName=table, Key={"tenant_id": {"S": tenant_id}}, ConsistentRead=True
    ).get("Item")
    return "current" if item else "missing"


def _failure(tenant_id: str, error: str, cause: str) -> dict:
    return {"tenant_id": tenant_id, "error": error, "cause": (cause or "")[:500]}


def evaluate(table: str, version: int, wave: dict, results: list[dict]) -> dict:
    migrated: list[str] = []
    failed: list[dict] = []
    answered = set()
    for r in results:
        tenant_id = r.get("tenant_id")
        if not isinstance(tenant_id, str):
            raise InvalidInput(f"result without tenant_id: {r!r}")
        answered.add(tenant_id)
        if not r.get("ok"):
            failed.append(_failure(tenant_id, str(r.get("error") or "Failed"),
                                   str(r.get("cause") or "")))
            continue
        reported = r.get("schema_ver")
        if not isinstance(reported, int) or reported < version:
            failed.append(_failure(tenant_id, "SchemaVersionBehind",
                                   f"worker reported schema_ver {reported!r}, expected {version}"))
            continue
        if record_schema_ver(table, tenant_id, version) == "missing":
            failed.append(_failure(tenant_id, "TenantRowMissing",
                                   "the tenants row is gone (deleted during the rollout?)"))
            continue
        migrated.append(tenant_id)
    for tenant_id in wave.get("tenants", []):
        if tenant_id not in answered:  # cannot happen with a Map, but never count it as done
            failed.append(_failure(tenant_id, "NoResult", "the wave returned no result"))

    max_failures = int(wave.get("max_failures", 0))
    halt = len(failed) > max_failures
    total = len(wave.get("tenants", [])) or len(results)
    label = "canary wave" if wave.get("canary") else f"wave {wave.get('wave')}"
    summary = (
        f"{label}: {len(migrated)}/{total} migrated to v{version}, "
        f"{len(failed)} failed (max {max_failures})"
    )
    if failed:
        listed = ", ".join(f"{f['tenant_id']} ({f['error']})" for f in failed[:MAX_LISTED])
        more = f" and {len(failed) - MAX_LISTED} more" if len(failed) > MAX_LISTED else ""
        summary += f": {listed}{more}"
    if halt:
        summary += ". Rollout halted."
    return {
        "wave": wave.get("wave"),
        "canary": bool(wave.get("canary")),
        "migrated": sorted(migrated),
        "failed": sorted(failed, key=lambda f: f["tenant_id"]),
        "max_failures": max_failures,
        "halt": halt,
        "summary": summary,
    }


def lambda_handler(event: dict, context: Any = None) -> dict:
    try:
        version = int(event["version"])
        wave = event["wave"]
        results = event["results"]
    except (KeyError, TypeError, ValueError) as exc:
        raise InvalidInput(f"bad input: {exc}") from None
    if not isinstance(wave, dict) or not isinstance(results, list):
        raise InvalidInput("wave must be an object and results a list")
    out = evaluate(os.environ["TENANTS_TABLE_NAME"], version, wave, results)
    logger.info(json.dumps({"version": version, **out}))
    return out
