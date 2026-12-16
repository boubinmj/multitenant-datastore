"""CP-06 delete step: ask every worker task to drop the tenant (lease, replication, local files).

Runs INSIDE the worker VPC (the worker API on :8080 only accepts traffic from the VPC). It makes
no AWS calls.

Input (from the CP-07 assign Lambda, run as the workflow's ListWorkers step):
    {"tenant_id": "acme-corp", "candidates": ["10.0.1.23:8080", ...],
     "current_owner": "10.0.1.23:8080" | null}

Sends `DELETE http://{addr}/tenants/{tenant_id}` to every candidate: the live owner releases its
lease and stops replicating, and any task holding a stale `.db` from an earlier attempt removes
it. Contract: docs/interfaces/delete-workflow.md ("Worker endpoint").

Answers:
- 200: the task dropped whatever it had for the tenant (possibly nothing). Done.
- 405, or 404 without an error code: the worker has no DELETE endpoint yet (FastAPI answers
  405 because POST exists on the same path). Logged and recorded in `unsupported`. With
  REQUIRE_WORKER_DELETE=true this fails the step instead (WorkerDeleteUnsupported).
- 409 TENANT_NOT_DELETING: the worker saw a status other than DELETING / DELETED. Fails the step
  (TenantNotDeleting): the workflow only runs for DELETING tenants, so the row and the worker
  disagree and a person should look.
- anything else (timeout, refused, 5xx): if that task is the live owner, WorkerUnavailable (the
  workflow retries). A non-owner is only recorded in `skipped`: it holds no lease, its leftover
  file is stale, and the worker must not re-open a deleted tenant's file (delete-workflow.md).

Output: {"released": [...], "unsupported": [...], "skipped": [...]}

Environment:
    WORKER_TIMEOUT_SECONDS   per-request timeout (default 10)
    REQUIRE_WORKER_DELETE    "true" to fail when a worker has no DELETE endpoint (default false)
"""

from __future__ import annotations

import json
import logging
import os
import re
import urllib.error
import urllib.request
from typing import Any

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Same patterns as create_db (CP-05). The URL is built only from matches.
TENANT_ID = re.compile(r"[a-z0-9][a-z0-9-]{2,39}")
ADDRESS = re.compile(r"[0-9]{1,3}(\.[0-9]{1,3}){3}:[0-9]{1,5}|[a-z0-9.-]{1,253}:[0-9]{1,5}")


class WorkerUnavailable(Exception):
    """The live owner could not be reached or answered 5xx (retryable)."""


class WorkerDeleteUnsupported(Exception):
    """A worker has no DELETE /tenants/{id} and REQUIRE_WORKER_DELETE is on."""


class TenantNotDeleting(Exception):
    """A worker refused: it reads a status other than DELETING / DELETED for the tenant."""


class InvalidInput(Exception):
    """Bad tenant_id or address in the step input (a bug upstream; not retried)."""


# Straight to the worker: never through an HTTP(S)_PROXY from the environment.
_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def delete(url: str, timeout: float) -> tuple[int, bytes]:
    """DELETE; returns (status, body) for any HTTP answer."""
    req = urllib.request.Request(url, method="DELETE")
    try:
        with _opener.open(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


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


def _check(event: dict) -> tuple[str, list[str], str | None]:
    tenant_id = event.get("tenant_id", "")
    if not isinstance(tenant_id, str) or not TENANT_ID.fullmatch(tenant_id):
        raise InvalidInput(f"invalid tenant_id: {tenant_id!r}")
    candidates = event.get("candidates") or []
    owner = event.get("current_owner")
    for addr in [*candidates, *([owner] if owner else [])]:
        if not isinstance(addr, str) or not ADDRESS.fullmatch(addr):
            raise InvalidInput(f"invalid worker address: {addr!r}")
    # The owner first, and every address once.
    ordered = list(dict.fromkeys([*([owner] if owner else []), *candidates]))
    return tenant_id, ordered, owner


def lambda_handler(event: dict, _context: Any = None) -> dict:
    tenant_id, addresses, owner = _check(event)
    timeout = float(os.environ.get("WORKER_TIMEOUT_SECONDS", "10"))
    require = os.environ.get("REQUIRE_WORKER_DELETE", "false").lower() == "true"

    released: list[str] = []
    unsupported: list[str] = []
    skipped: list[str] = []
    owner_failed: str | None = None
    for addr in addresses:
        try:
            status, body = delete(f"http://{addr}/tenants/{tenant_id}", timeout)
        except (OSError, urllib.error.URLError) as e:
            status, body, code = None, b"", str(e)
        else:
            code = _error_code(body)
        logger.info(json.dumps({"tenant_id": tenant_id, "addr": addr, "status": status,
                                "code": code, "owner": addr == owner}))

        if status == 200:
            released.append(addr)
        elif status == 405 or (status == 404 and code is None):
            unsupported.append(addr)
        elif status == 409 and code == "TENANT_NOT_DELETING":
            raise TenantNotDeleting(f"{addr} refused to drop {tenant_id}: not DELETING")
        elif addr == owner:
            owner_failed = f"{addr}: HTTP {status} {code or ''}".strip()
        else:
            skipped.append(addr)

    if owner_failed:
        raise WorkerUnavailable(f"owner of {tenant_id} did not drop it: {owner_failed}")
    if unsupported:
        logger.warning(json.dumps({"tenant_id": tenant_id, "unsupported": unsupported,
                                   "note": "worker has no DELETE /tenants/{id}; lease and "
                                           "local file are left on it"}))
        if require:
            raise WorkerDeleteUnsupported(f"no DELETE /tenants/{{id}} on {unsupported}")
    return {"released": released, "unsupported": unsupported, "skipped": skipped}
