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
  405 because POST exists on the same path).
  - From the live owner: WorkerDeleteUnsupported, always (fail closed). The owner may still hold
    the lease, the file and a running replicator that would upload into the prefix after
    DeleteBackups emptied it, so the run must stop before any backup is deleted. The tenant stays
    DELETING until the workers have the endpoint and the delete is retried.
  - From any other task: it holds no lease and replicates nothing, so it is recorded in
    `unsupported` and the step carries on, unless REQUIRE_WORKER_DELETE=true.
- 409 TENANT_NOT_DELETING: the worker saw a status other than DELETING / DELETED. Fails the step
  (TenantNotDeleting): the workflow only runs for DELETING tenants, so the row and the worker
  disagree and a person should look.
- anything else (timeout, refused, truncated reply, 5xx): if that task is the live owner, WorkerUnavailable (the
  workflow retries). A non-owner is only recorded in `skipped`: it holds no lease, its leftover
  file is stale, and the worker must not re-open a deleted tenant's file (delete-workflow.md).

Output: {"released": [...], "unsupported": [...], "skipped": [...]}

Environment:
    WORKER_TIMEOUT_SECONDS   per-request timeout (default 10)
    REQUIRE_WORKER_DELETE    "true" to fail also when a NON-owner has no DELETE endpoint
                             (default false; the owner lacking it always fails the step)
"""

from __future__ import annotations

import http.client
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
    """The live owner (or, with REQUIRE_WORKER_DELETE, any task) has no DELETE /tenants/{id}."""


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
        # HTTPException: a truncated reply (IncompleteRead) or a garbled one, from resp.read()
        # or e.read(). Not an answer we can trust, so treat it like no answer at all.
        except (OSError, urllib.error.URLError, http.client.HTTPException) as e:
            status, body, code = None, b"", str(e)
        else:
            code = _error_code(body)
        logger.info(json.dumps({"tenant_id": tenant_id, "addr": addr, "status": status,
                                "code": code, "owner": addr == owner}))

        if status == 200:
            released.append(addr)
        elif status == 405 or (status == 404 and code is None):
            if addr == owner:
                # Fail closed: nothing after this step may run while the owner may still write.
                raise WorkerDeleteUnsupported(
                    f"live owner {addr} of {tenant_id} has no DELETE /tenants/{{id}}; "
                    "backups are left in place"
                )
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
                                   "note": "non-owner has no DELETE /tenants/{id}; its stale "
                                           "local file is left on it"}))
        if require:
            raise WorkerDeleteUnsupported(f"no DELETE /tenants/{{id}} on {unsupported}")
    return {"released": released, "unsupported": unsupported, "skipped": skipped}
