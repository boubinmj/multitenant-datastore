"""CP-05 provision step: tell the chosen worker task to take the tenant and create its .db.

Runs INSIDE the worker VPC (the worker API on :8080 only accepts traffic from the VPC). Its one
AWS call, a placement-table read, goes through the VPC's DynamoDB gateway endpoint.

Tries `candidates` (from the CP-07 assign Lambda) in order with `POST http://{addr}/tenants/{tenant_id}`:
- 201: the task took the lease and created `{tenant_id}.db`. Done.
- 409 TENANT_EXISTS: the file is already on that task (an earlier attempt got this far). The
  worker answers this before it looks at the lease, so it does NOT mean the task owns the
  tenant. Done only if the placement table shows a live lease held by this address; otherwise
  the file is stale (lease lost or expired), and we try the next candidate.
- 409 WRONG_OWNER: another task holds the lease. Try the next candidate.
- anything else (timeout, refused, 5xx): try the next candidate, remember the failure.

If nobody accepted: WorkerUnavailable when some task could not be reached (the workflow
retries); otherwise NoLiveLease when a task had a stale file, or NoOwnerAccepted when every task
said WRONG_OWNER (both roll back: retrying can't help until the worker re-acquires the lease).

Input:  {"tenant_id": "acme-corp", "candidates": ["10.0.1.23:8080", ...]}
Output: {"owner_addr", "owner_task", "epoch", "created"}

Environment:
    PLACEMENT_TABLE_NAME     mtdb-dev-placement
    WORKER_TIMEOUT_SECONDS   per-request timeout (default 5)
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import urllib.error
import urllib.request
from typing import Any

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Same pattern as the tenant API (tenants-table.md). The URL path is built only from a match.
TENANT_ID = re.compile(r"[a-z0-9][a-z0-9-]{2,39}")
# ip:port only: never let the input point this function at an arbitrary URL.
ADDRESS = re.compile(r"[0-9]{1,3}(\.[0-9]{1,3}){3}:[0-9]{1,5}|[a-z0-9.-]{1,253}:[0-9]{1,5}")


class WorkerUnavailable(Exception):
    """No candidate accepted, and at least one could not be reached (retryable)."""


class NoOwnerAccepted(Exception):
    """Every candidate answered WRONG_OWNER: another task owns the tenant but isn't listed."""


class NoLiveLease(Exception):
    """A task has the tenant's file but no live lease, and no other candidate took the tenant."""


class InvalidInput(Exception):
    """Bad tenant_id or address in the step input (a bug upstream; not retried)."""


# Copied from control_plane/placement_table.py (checked by tests/test_provision_lambdas.py).
TENANT_KEY = "tenant_id"
OWNER_TASK = "owner_task"
EPOCH = "epoch"
LEASE_UNTIL = "lease_until"
OWNER_ADDR = "owner_addr"
# The worker stops serving this long before its lease_until (LEASE_SAFETY_MARGIN_MS in the
# worker's main.py), so a lease closer to expiry than this doesn't count as live.
LEASE_SAFETY_MARGIN_MS = 2000

dynamodb: Any = None  # built on first use; tests swap in their own


def _dynamodb() -> Any:
    global dynamodb
    if dynamodb is None:
        dynamodb = boto3.client("dynamodb")
    return dynamodb


def _now_ms() -> int:
    return int(time.time() * 1000)


def live_lease(tenant_id: str, addr: str) -> dict | None:
    """The tenant's placement item if `addr` holds a live lease on it (consistent read)."""
    item = _dynamodb().get_item(
        TableName=os.environ["PLACEMENT_TABLE_NAME"],
        Key={TENANT_KEY: {"S": tenant_id}},
        ConsistentRead=True,
    ).get("Item")
    if not item or OWNER_TASK not in item or item.get(OWNER_ADDR, {}).get("S") != addr:
        return None
    if int(item.get(LEASE_UNTIL, {"N": "0"})["N"]) - LEASE_SAFETY_MARGIN_MS <= _now_ms():
        return None
    return item


def _error_code(body: bytes) -> str | None:
    """`code` from the edge error shape {"error": {...}}, or the older {"detail": {...}}."""
    try:
        data = json.loads(body)
    except ValueError:
        return None
    for key in ("error", "detail"):
        inner = data.get(key) if isinstance(data, dict) else None
        if isinstance(inner, dict) and isinstance(inner.get("code"), str):
            return inner["code"]
    return None


# Straight to the worker: never through an HTTP(S)_PROXY from the environment.
_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def post(url: str, timeout: float) -> tuple[int, bytes]:
    """POST with an empty body; returns (status, body) for any HTTP answer."""
    req = urllib.request.Request(url, data=b"", method="POST")
    try:
        with _opener.open(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def lambda_handler(event: dict, _context: Any = None) -> dict:
    tenant_id = event.get("tenant_id", "")
    candidates = event.get("candidates") or []
    if not isinstance(tenant_id, str) or not TENANT_ID.fullmatch(tenant_id):
        raise InvalidInput(f"invalid tenant_id: {tenant_id!r}")
    for addr in candidates:
        if not isinstance(addr, str) or not ADDRESS.fullmatch(addr):
            raise InvalidInput(f"invalid worker address: {addr!r}")

    timeout = float(os.environ.get("WORKER_TIMEOUT_SECONDS", "5"))
    unreachable: list[str] = []
    stale: list[str] = []
    for addr in candidates:
        try:
            status, body = post(f"http://{addr}/tenants/{tenant_id}", timeout)
        except (OSError, urllib.error.URLError) as e:
            logger.warning(json.dumps({"tenant_id": tenant_id, "addr": addr, "error": str(e)}))
            unreachable.append(addr)
            continue

        code = _error_code(body)
        logger.info(json.dumps({"tenant_id": tenant_id, "addr": addr, "status": status,
                                "code": code}))
        if status == 201:
            data = json.loads(body)
            return {
                "owner_addr": data.get("owner_addr") or addr,
                "owner_task": data.get("owner_task"),
                "epoch": data.get("epoch"),
                "created": True,
            }
        if status == 409 and code == "TENANT_EXISTS":
            lease = live_lease(tenant_id, addr)
            if lease is not None:
                return {
                    "owner_addr": addr,
                    "owner_task": lease[OWNER_TASK]["S"],
                    "epoch": int(lease[EPOCH]["N"]),
                    "created": False,
                }
            logger.warning(json.dumps({"tenant_id": tenant_id, "addr": addr,
                                       "stale_file": "no live lease held by this task"}))
            stale.append(addr)
            continue
        if status == 409 and code == "WRONG_OWNER":
            continue
        unreachable.append(addr)

    if unreachable:
        raise WorkerUnavailable(f"no worker accepted {tenant_id}; failed: {unreachable}")
    if stale:
        raise NoLiveLease(f"{tenant_id}.db exists on {stale} but no live lease is held there")
    raise NoOwnerAccepted(f"every candidate refused {tenant_id} with WRONG_OWNER")
