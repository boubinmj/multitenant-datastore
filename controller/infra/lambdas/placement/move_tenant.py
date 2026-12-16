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
  ROLLBACK_WINDOW_SECONDS. Then the target is probed once with a check-only adopt (it never
  acquires): if it answers 200 it finished late and the outcome is `moved`. If it does not hold
  the lease, the source is asked once more (the target may just have released it).
- `adopt_pending`: after that wait a restore is still running (the target, or the source on
  its adopt-back, answered 503), or that last adopt got no reply (a timeout, or the connection
  reset or dropped after the request went out: it may have taken the lease and started a
  restore). Not final: the restore may still succeed or fail and release
  the lease. The workflow waits and calls this Lambda again with this output (reconcile, below)
  until the move settles or RECONCILE_MAX_ATTEMPTS is used up (then logged at ERROR).
- `epoch_changed`: the source refused to take the tenant back with 409 EPOCH_MISMATCH even at
  the epoch it reported (see below). The tenant may have no owner until failover / the orphan
  sweep (CP-08, CP-09) places it from the current epoch. Logged at ERROR.

EPOCH_MISMATCH (409): a worker acquires on adopt only while the stored epoch still equals
`from_epoch` (one conditional write), so it never restores an older generation than the newest
one. Its answer carries the current `epoch`. On the target (step 2) it is handled like a failed
adopt: roll back to the source. On the source, the adopt is sent once more with the reported
epoch: the usual case is a target that acquired (e+1), failed its restore and released, so the
source restores from the newest generation (an unserved generation is empty and the worker
restores the newest one with a snapshot, placement-controller.md).
- `orphaned`: nobody adopted it, also after that wait, and no restore is running (every last
  adopt got an error answer or was never sent, e.g. connection refused). The tenant
  has no owner until failover / the orphan sweep (CP-08, CP-09) places it. Logged at ERROR.

Reconcile (input has "outcome": "adopt_pending"): ask the source to take the tenant back first.
200 means `rolled_back`. If the source answers WRONG_OWNER, probe the target (if it was asked
to adopt) with a check-only adopt, which never acquires: 200 means `moved`. If the target does
not hold the lease either (409), its restore may just have failed and released it, so ask the
source once more: 200 is `rolled_back`, WRONG_OWNER means a third task owns it
(`owner_changed`). After the first adopt the target is only ever probed check-only, so a
target that released after a failed restore is never made to restore again. A 503, a timeout
or a reset from either keeps it `adopt_pending`.

Input:  {"tenant_id", "from_addr", "from_task", "from_epoch", "to_addr"}  (one planned move),
        or an earlier `adopt_pending` output
Output: the input plus {"outcome", "epoch", "detail", "target_asked", "reconcile_attempts",
        "reconcile_more"}. `reconcile_more` is true only for `adopt_pending` with attempts left.

Environment:
    DRAIN_TIMEOUT_SECONDS   (default 60: the source waits for its final WAL sync)
    ADOPT_TIMEOUT_SECONDS   (default 120: the target restores the database first)
    ROLLBACK_WINDOW_SECONDS (default 180: how long to keep asking the source to take it back)
    ROLLBACK_INTERVAL_SECONDS (default 10: pause between those asks)
    RECONCILE_MAX_ATTEMPTS  (default 20: reconcile calls for an `adopt_pending` move)
"""

from __future__ import annotations

import errno
import http.client
import json
import logging
import os
import re
import socket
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
ADOPT_PENDING = "adopt_pending"
ORPHANED = "orphaned"
EPOCH_CHANGED = "epoch_changed"

# Adopt results that leave the lease's holder unknown: settle them later, never as orphaned.
UNSETTLED = ("restoring", "no_reply")


# Rollback: how long to keep asking the source to take the tenant back (a timed-out target may
# still be restoring and holding the lease), and how long to wait between asks.
ROLLBACK_WINDOW_SECONDS = 180
ROLLBACK_INTERVAL_SECONDS = 10
# An adopt_pending move is reconciled up to this many times (the workflow waits between calls).
RECONCILE_MAX_ATTEMPTS = 20

_sleep = time.sleep  # tests replace these two
_monotonic = time.monotonic


class InvalidInput(Exception):
    """Bad tenant_id, address or epoch in the step input (a bug upstream; not retried)."""


class NoAnswer(Exception):
    """Timeout, refused or reset: no HTTP answer from the worker.

    `maybe_received` is true unless the request certainly never reached the worker (connection
    refused, host or network unreachable, name not resolved). A timeout, a reset or a dropped
    connection while waiting for the answer can come after the worker acted on the request
    (an adopt may have taken the lease and started a restore).
    """

    def __init__(self, message: str, *, maybe_received: bool = True) -> None:
        super().__init__(message)
        self.maybe_received = maybe_received


# Errors that happen before the request is sent: the worker cannot have acted on it.
_NOT_SENT_ERRNOS = {errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH}


def _maybe_received(e: BaseException) -> bool:
    reason = e.reason if isinstance(e, urllib.error.URLError) else e
    if not isinstance(reason, BaseException):  # URLError with a text reason: never sent
        return False
    if isinstance(reason, (ConnectionRefusedError, socket.gaierror)):
        return False
    return not (isinstance(reason, OSError) and reason.errno in _NOT_SENT_ERRNOS)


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
        try:
            with _opener.open(req, timeout=timeout) as resp:
                status, raw = resp.status, resp.read()
        except urllib.error.HTTPError as e:
            # An error status: its body is read from the same connection and can time out,
            # reset or come short like any other, so read it inside the outer handler.
            with e:
                status, raw = e.code, e.read()
    except (OSError, http.client.HTTPException) as e:
        # URLError (an OSError) wraps errors while connecting or sending; a timeout, reset or
        # half-read answer while reading comes as TimeoutError, ConnectionResetError,
        # RemoteDisconnected or IncompleteRead.
        raise NoAnswer(str(e) or type(e).__name__, maybe_received=_maybe_received(e)) from e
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


def _adopt(
    addr: str, tenant_id: str, from_epoch: int, timeout: float, *, check_only: bool = False
) -> tuple[str, Any]:
    """('ok', epoch) | ('wrong_owner', None) | ('epoch_mismatch', reason) | ('restoring', reason)
    | ('no_reply', reason) | ('failed', reason).

    `epoch_mismatch` (409 EPOCH_MISMATCH): the lease is free, but its epoch is no longer
    `from_epoch`. The worker acquires only on a matching epoch (one conditional write), so it
    did not take the lease and restored nothing. The value is the current epoch from the
    answer (None if it gave none).

    `check_only` asks the worker about a lease it already holds and never lets it acquire one
    (`{"check_only": true}`): 200 serving, 503 still restoring, 409 WRONG_OWNER if it does not
    hold the lease. The controller probes the target this way after the first adopt, so a
    target whose restore failed and released the lease is never made to acquire and restore
    again (the rollback goes to the source).

    503 is the worker contract's answer to a repeat adopt while this task's restore of the
    tenant is still running: it holds the lease, but is not serving yet. `no_reply` (timeout,
    or the connection reset or dropped after the request went out) is not known either way:
    the worker may hold the lease, and this very adopt may have started a restore. Only
    `failed` (an error answer, or the request never sent, e.g. refused) says it did not adopt.
    """
    request = {"from_epoch": from_epoch}
    if check_only:
        request["check_only"] = True
    try:
        status, body = post_json(f"http://{addr}/tenants/{tenant_id}/adopt", request, timeout)
    except NoAnswer as e:
        if e.maybe_received:
            return "no_reply", f"no reply: {e}"
        return "failed", f"not sent: {e}"
    if status == 200 and isinstance(body.get("epoch"), int):
        return "ok", body["epoch"]
    if status == 409 and error_code(body) == "WRONG_OWNER":
        return "wrong_owner", None
    if status == 409 and error_code(body) == "EPOCH_MISMATCH":
        current = body.get("epoch")
        valid = isinstance(current, int) and not isinstance(current, bool)
        return "epoch_mismatch", current if valid else None
    if status == 503:
        return "restoring", f"HTTP 503 {error_code(body) or ''}".strip()
    return "failed", f"HTTP {status} {error_code(body) or ''}".strip()


def _adopt_source(addr: str, tenant_id: str, from_epoch: int, timeout: float) -> tuple[str, Any]:
    """A normal adopt to the source; on EPOCH_MISMATCH, once more at the epoch it reported.

    Returns what `_adopt` returns, except that a final `epoch_mismatch` carries a description.
    """
    result, value = _adopt(addr, tenant_id, from_epoch, timeout)
    if result == "epoch_mismatch" and value is not None and value > from_epoch:
        result, value = _adopt(addr, tenant_id, value, timeout)
    if result == "epoch_mismatch":
        value = f"EPOCH_MISMATCH (epoch {value})"
    return result, value


def _finisher(event: dict, *, target_asked: bool, attempts: int = 0):
    """`done(outcome, epoch, detail)` builds the step output and logs it."""
    max_attempts = int(os.environ.get("RECONCILE_MAX_ATTEMPTS", str(RECONCILE_MAX_ATTEMPTS)))

    def done(outcome: str, new_epoch: int | None = None, detail: str = "") -> dict:
        more = outcome == ADOPT_PENDING and attempts < max_attempts
        out = {**event, "outcome": outcome, "epoch": new_epoch, "detail": detail,
               "target_asked": target_asked, "reconcile_attempts": attempts,
               "reconcile_more": more}
        stuck = outcome in (ORPHANED, EPOCH_CHANGED) or (outcome == ADOPT_PENDING and not more)
        log = logger.error if stuck else logger.info
        log(json.dumps(out))
        return out

    return done


def move(event: dict) -> dict:
    _check(event)
    tenant_id, source, target = event["tenant_id"], event["from_addr"], event["to_addr"]
    epoch = event["from_epoch"]
    drain_timeout = float(os.environ.get("DRAIN_TIMEOUT_SECONDS", "60"))
    adopt_timeout = float(os.environ.get("ADOPT_TIMEOUT_SECONDS", "120"))
    done = _finisher(event, target_asked=False)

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
        done = _finisher(event, target_asked=True)
        result, value = _adopt(target, tenant_id, epoch, adopt_timeout)
        if result == "ok":
            if value != epoch + 1:
                # Another acquire happened in between; the target still owns it now.
                logger.warning(json.dumps({"tenant_id": tenant_id, "expected_epoch": epoch + 1,
                                           "epoch": value}))
            return done(MOVED, value)
        if result == "wrong_owner":
            return done(OWNER_CHANGED, detail="another task acquired the tenant after the drain")
        if result == "epoch_mismatch":
            value = f"EPOCH_MISMATCH (epoch {value})"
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

    last, source_result = "no attempt", None
    while True:
        result, value = _adopt_source(source, tenant_id, epoch, adopt_timeout)
        if result == "ok":
            return done(ROLLED_BACK, value, detail=detail)
        if result == "epoch_mismatch":
            return done(EPOCH_CHANGED, detail=f"{detail}; source adopt-back: {value}")
        last = "WRONG_OWNER" if result == "wrong_owner" else value
        source_result = result
        if _monotonic() + interval >= deadline:
            break
        _sleep(interval)

    # The window is over. If the target was asked to adopt, a check-only probe tells us its
    # state without letting it acquire again: 200 means it finished restoring and owns the
    # tenant. (If the drain got no answer the target was never asked: don't start a takeover.)
    value, target_result = "not asked", None
    if target_asked:
        target_result, value = _adopt(target, tenant_id, epoch, adopt_timeout, check_only=True)
        if target_result == "ok":
            return done(MOVED, value, detail=f"{detail}; the target finished adopting late")
        if target_result == "wrong_owner" and last == "WRONG_OWNER":
            # The target does not hold it (any more): its restore may have failed and released
            # the lease after the source's last ask. Give the source one more chance.
            result, again = _adopt_source(source, tenant_id, epoch, adopt_timeout)
            if result == "ok":
                return done(ROLLED_BACK, again, detail=detail)
            if result == "epoch_mismatch":
                return done(EPOCH_CHANGED, detail=f"{detail}; source adopt-back: {again}")
            last, source_result = ("WRONG_OWNER" if result == "wrong_owner" else again), result
        value = "WRONG_OWNER" if target_result == "wrong_owner" else value
    # A restore is still running (503), or an adopt got no reply (timeout, reset) and may have
    # taken the lease and started one. It may yet succeed (moved) or fail and release the lease (then the source
    # must take the tenant back): don't call it orphaned. The workflow reconciles later.
    for who, result, reason in (("target", target_result, value),
                                ("source", source_result, last)):
        if result in UNSETTLED:
            what = ("is still restoring" if result == "restoring"
                    else "did not answer its last adopt")
            return done(
                ADOPT_PENDING,
                detail=f"{detail}; the {who} {what} after the rollback window ({reason})",
            )
    return done(
        ORPHANED,
        detail=f"{detail}; source adopt-back kept failing ({last}) and the target "
        f"does not own it ({value})",
    )


def reconcile(event: dict) -> dict:
    """Settle an `adopt_pending` move: source first, then the target. Never waits itself."""
    _check(event)
    tenant_id, source, target = event["tenant_id"], event["from_addr"], event["to_addr"]
    epoch = event["from_epoch"]
    adopt_timeout = float(os.environ.get("ADOPT_TIMEOUT_SECONDS", "120"))
    attempts = event.get("reconcile_attempts", 0)
    if not isinstance(attempts, int) or isinstance(attempts, bool) or attempts < 0:
        raise InvalidInput(f"invalid reconcile_attempts: {attempts!r}")
    target_asked = event.get("target_asked") is True
    move_input = {k: v for k, v in event.items() if k not in _OUTPUT_KEYS}
    done = _finisher(move_input, target_asked=target_asked, attempts=attempts + 1)
    # Keep the move's own detail; drop what an earlier reconcile call appended.
    detail = str(event.get("detail") or "").split("; reconcile", 1)[0]

    # 1. The source. If the restore failed and released the lease, the source takes it back
    #    here. Asking the source first means a released target is never asked to restore again.
    result, value = _adopt_source(source, tenant_id, epoch, adopt_timeout)
    if result == "ok":
        return done(ROLLED_BACK, value, detail=f"{detail}; reconciled: the source took it back")
    if result == "epoch_mismatch":
        return done(EPOCH_CHANGED, detail=f"{detail}; reconcile: source {value}")
    if result != "wrong_owner":
        return done(ADOPT_PENDING, detail=f"{detail}; reconcile: source {value}")

    # 2. Someone holds the lease: the target, finished or still restoring, or a third task.
    #    Check-only: if the target released the lease since step 1, this must not make it
    #    acquire and restore again.
    if not target_asked:
        return done(ADOPT_PENDING, detail=f"{detail}; reconcile: source WRONG_OWNER")
    result, value = _adopt(target, tenant_id, epoch, adopt_timeout, check_only=True)
    if result == "ok":
        return done(MOVED, value, detail=f"{detail}; reconciled: the target is serving")
    if result != "wrong_owner":
        return done(ADOPT_PENDING, detail=f"{detail}; reconcile: target {value}")

    # 3. The target does not hold it. Either its restore failed and released the lease after
    #    step 1 (the source can take it back now), or a third task holds it.
    result, value = _adopt_source(source, tenant_id, epoch, adopt_timeout)
    if result == "ok":
        return done(ROLLED_BACK, value, detail=f"{detail}; reconciled: the source took it back")
    if result == "wrong_owner":
        return done(OWNER_CHANGED, detail=f"{detail}; reconciled: another task owns it")
    if result == "epoch_mismatch":
        return done(EPOCH_CHANGED, detail=f"{detail}; reconcile: source {value}")
    return done(ADOPT_PENDING, detail=f"{detail}; reconcile: source {value}")


_OUTPUT_KEYS = ("outcome", "epoch", "detail", "target_asked", "reconcile_attempts",
                "reconcile_more")


def lambda_handler(event: dict, _context: Any = None) -> dict:
    if event.get("outcome") == ADOPT_PENDING:
        return reconcile(event)
    return move(event)
