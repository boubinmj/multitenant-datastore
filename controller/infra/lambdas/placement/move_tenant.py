"""CP-07 rebalance, step 2: move one tenant between worker tasks with the drain handshake.

Runs INSIDE the worker VPC (the worker API on :8080 only accepts traffic from the VPC). It makes
no AWS calls. The workers do every placement write themselves, through the conditional writes
of the lease protocol, so the epoch goes up by exactly one per move.

    controller                    source task (epoch e)            target task
        │ POST /tenants/{id}/drain  │                                  │
        │   {"epoch": e} ──────────►│ stop taking statements           │
        │                           │ finish the running one           │
        │                           │ final WAL sync to gen-e (CL-07)  │
        │                           │ release lease (epoch stays e)    │
        │◄────────── 200 released ──│                                  │
        │ POST /tenants/{id}/adopt {"from_epoch": e} ─────────────────►│ acquire: epoch e+1
        │                                                              │ restore gen-e (CL-06)
        │                                                              │ replicate to gen-(e+1)
        │◄─────────────────────────────────────── 200 {"epoch": e+1} ──│ serve

Outcomes (the step never raises for a worker answer, so one bad move doesn't stop the run):
- `moved`: drained and adopted. `epoch` is the target's new epoch (e+1).
- `owner_changed`: the source no longer holds epoch e (409 WRONG_OWNER on the drain), or the
  target answered the adopt with WRONG_OWNER: someone else moved it. Nothing more done.
- `drain_refused`: the source answered drain with an error. It still owns the tenant (it only
  releases right before answering 200). Nothing done.
- `rolled_back`: the target did not adopt, or the drain got no answer; the source adopted the
  tenant back (adopt is idempotent, so a source that never released keeps its lease). If the
  source answers WRONG_OWNER, the target may still be restoring and holding the lease (its
  adopt timed out), so the source is asked again every ROLLBACK_INTERVAL_SECONDS for up to
  ROLLBACK_WINDOW_SECONDS. Then the target is asked once more: if it answers 200 it finished
  late and the outcome is `moved`.
- `orphaned`: nobody adopted it, also after that wait. The tenant has no owner until failover / the orphan sweep
  (CP-08, CP-09) places it. Logged at ERROR.

Input:  {"tenant_id", "from_addr", "from_task", "from_epoch", "to_addr"}  (one planned move)
Output: the input plus {"outcome", "epoch", "detail"}

Environment:
    DRAIN_TIMEOUT_SECONDS   (default 60: the source waits for its final WAL sync)
    ADOPT_TIMEOUT_SECONDS   (default 120: the target restores the database first)
    ROLLBACK_WINDOW_SECONDS (default 180: how long to keep asking the source to take it back)
    ROLLBACK_INTERVAL_SECONDS (default 10: pause between those asks)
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

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Same checks as provision/create_db.py: URLs are built only from values that match.
TENANT_ID = re.compile(r"[a-z0-9][a-z0-9-]{2,39}")
ADDRESS = re.compile(r"[0-9]{1,3}(\.[0-9]{1,3}){3}:[0-9]{1,5}|[a-z0-9.-]{1,253}:[0-9]{1,5}")

MOVED = "moved"
OWNER_CHANGED = "owner_changed"
DRAIN_REFUSED = "drain_refused"
ROLLED_BACK = "rolled_back"
ORPHANED = "orphaned"


# Rollback: how long to keep asking the source to take the tenant back (a timed-out target may
# still be restoring and holding the lease), and how long to wait between asks.
ROLLBACK_WINDOW_SECONDS = 180
ROLLBACK_INTERVAL_SECONDS = 10

_sleep = time.sleep  # tests replace these two
_monotonic = time.monotonic


class InvalidInput(Exception):
    """Bad tenant_id, address or epoch in the step input (a bug upstream; not retried)."""


class NoAnswer(Exception):
    """Timeout, refused or reset: we don't know what the worker did."""


# Straight to the worker: never through an HTTP(S)_PROXY from the environment.
_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def post_json(url: str, body: dict, timeout: float) -> tuple[int, dict]:
    """POST JSON; returns (status, parsed body or {}) for any HTTP answer."""
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with _opener.open(req, timeout=timeout) as resp:
            status, raw = resp.status, resp.read()
    except urllib.error.HTTPError as e:
        status, raw = e.code, e.read()
    except (OSError, urllib.error.URLError) as e:
        raise NoAnswer(str(e)) from e
    try:
        data = json.loads(raw) if raw else {}
    except ValueError:
        data = {}
    return status, data if isinstance(data, dict) else {}


def error_code(body: dict) -> str | None:
    """`code` from the edge error shape {"error": {...}}, or the older {"detail": {...}}."""
    for key in ("error", "detail"):
        inner = body.get(key)
        if isinstance(inner, dict) and isinstance(inner.get("code"), str):
            return inner["code"]
    return None


def _check(event: dict) -> None:
    if not isinstance(event.get("tenant_id"), str) or not TENANT_ID.fullmatch(event["tenant_id"]):
        raise InvalidInput(f"invalid tenant_id: {event.get('tenant_id')!r}")
    for key in ("from_addr", "to_addr"):
        if not isinstance(event.get(key), str) or not ADDRESS.fullmatch(event[key]):
            raise InvalidInput(f"invalid {key}: {event.get(key)!r}")
    if event["from_addr"] == event["to_addr"]:
        raise InvalidInput("from_addr and to_addr are the same task")
    epoch = event.get("from_epoch")
    if not isinstance(epoch, int) or isinstance(epoch, bool) or epoch < 1:
        raise InvalidInput(f"invalid from_epoch: {epoch!r}")


def _adopt(addr: str, tenant_id: str, from_epoch: int, timeout: float) -> tuple[str, Any]:
    """('ok', epoch) | ('wrong_owner', None) | ('failed', reason)."""
    try:
        status, body = post_json(
            f"http://{addr}/tenants/{tenant_id}/adopt", {"from_epoch": from_epoch}, timeout
        )
    except NoAnswer as e:
        return "failed", f"no answer: {e}"
    if status == 200 and isinstance(body.get("epoch"), int):
        return "ok", body["epoch"]
    if status == 409 and error_code(body) == "WRONG_OWNER":
        return "wrong_owner", None
    return "failed", f"HTTP {status} {error_code(body) or ''}".strip()


def move(event: dict) -> dict:
    _check(event)
    tenant_id, source, target = event["tenant_id"], event["from_addr"], event["to_addr"]
    epoch = event["from_epoch"]
    drain_timeout = float(os.environ.get("DRAIN_TIMEOUT_SECONDS", "60"))
    adopt_timeout = float(os.environ.get("ADOPT_TIMEOUT_SECONDS", "120"))

    def done(outcome: str, new_epoch: int | None = None, detail: str = "") -> dict:
        out = {**event, "outcome": outcome, "epoch": new_epoch, "detail": detail}
        log = logger.error if outcome == ORPHANED else logger.info
        log(json.dumps(out))
        return out

    # 1. Drain the source. It answers 200 only after it has released the lease.
    drained = False
    try:
        status, body = post_json(
            f"http://{source}/tenants/{tenant_id}/drain", {"epoch": epoch}, drain_timeout
        )
    except NoAnswer as e:
        drain_detail = f"drain: no answer: {e}"  # it may or may not have released
    else:
        if status == 200 and body.get("released") is True:
            drained = True
        elif status == 409 and error_code(body) == "WRONG_OWNER":
            return done(OWNER_CHANGED, detail="source no longer holds this epoch")
        else:
            return done(DRAIN_REFUSED, detail=f"drain: HTTP {status} {error_code(body) or ''}")

    # 2. Adopt on the target: it acquires (epoch + 1) and restores.
    if drained:
        result, value = _adopt(target, tenant_id, epoch, adopt_timeout)
        if result == "ok":
            if value != epoch + 1:
                # Another acquire happened in between; the target still owns it now.
                logger.warning(json.dumps({"tenant_id": tenant_id, "expected_epoch": epoch + 1,
                                           "epoch": value}))
            return done(MOVED, value)
        if result == "wrong_owner":
            return done(OWNER_CHANGED, detail="another task acquired the tenant after the drain")
        drain_detail = f"adopt on target: {value}"

    # 3. Give it back to the source (a no-op if the source never released). WRONG_OWNER here
    #    does not yet mean someone else owns the tenant: a target that timed out may still be
    #    restoring and holding the lease, and may yet fail and release it. Keep asking the
    #    source while that can happen, then ask the target for its final state.
    return _recover(event, drain_detail, adopt_timeout, done, target_asked=drained)


def _recover(
    event: dict, detail: str, adopt_timeout: float, done, *, target_asked: bool
) -> dict:
    tenant_id, source, target = event["tenant_id"], event["from_addr"], event["to_addr"]
    epoch = event["from_epoch"]
    window = float(os.environ.get("ROLLBACK_WINDOW_SECONDS", str(ROLLBACK_WINDOW_SECONDS)))
    interval = float(os.environ.get("ROLLBACK_INTERVAL_SECONDS", str(ROLLBACK_INTERVAL_SECONDS)))
    deadline = _monotonic() + window

    last = "no attempt"
    while True:
        result, value = _adopt(source, tenant_id, epoch, adopt_timeout)
        if result == "ok":
            return done(ROLLED_BACK, value, detail=detail)
        last = value if result == "failed" else "WRONG_OWNER"
        if _monotonic() + interval >= deadline:
            break
        _sleep(interval)

    # The window is over. If the target was asked to adopt, its adopt is idempotent, so asking
    # again tells us its final state: 200 means it finished restoring and owns the tenant.
    # (If the drain got no answer the target was never asked: don't start a takeover here.)
    value = "not asked"
    if target_asked:
        result, value = _adopt(target, tenant_id, epoch, adopt_timeout)
        if result == "ok":
            return done(MOVED, value, detail=f"{detail}; the target finished adopting late")
    return done(
        ORPHANED,
        detail=f"{detail}; source adopt-back kept failing ({last}) and the target "
        f"does not own it ({value})",
    )


def lambda_handler(event: dict, _context: Any = None) -> dict:
    return move(event)
