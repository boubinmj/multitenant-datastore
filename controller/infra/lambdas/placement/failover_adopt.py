"""CP-08 failover, step 2: have a running task adopt one orphaned tenant.

Runs INSIDE the worker VPC (the worker API on :8080). Its only AWS call is a GetItem on the
placement table (through the VPC's DynamoDB gateway endpoint) when a pending task stops
answering. Unlike a rebalance
move there is no source to drain: the old owner stopped and its lease has expired. The target
acquires the lease (epoch e+1, a conditional write, so only one task can win) and restores from
`gen-{e}` in S3, which holds everything the old owner had replicated (Litestream, CL-07). The
same `adopt` endpoint as the rebalance (placement-controller.md, CL-06); nothing new is asked
of the worker.

    controller                                     target task
        │ POST /tenants/{id}/adopt {"from_epoch": e} ──►│ acquire: epoch e+1
        │                                               │ restore gen-e from S3
        │                                               │ replicate to gen-(e+1), serve
        │◄──────────────────────── 200 {"epoch": e+1} ──│

Targets are tried in order (`to_addr`, then `candidates`):
- 200: `adopted`, `epoch` is the new epoch.
- 409 WRONG_OWNER: another task holds the lease (another failover run, a rebalance, or the
  task the old owner handed it to): `owner_changed`. Nothing more done.
- 409 EPOCH_MISMATCH: the lease is free but at a newer epoch than the plan read (another run
  acquired and released it since). The worker acquires only on a matching epoch, so it took
  nothing and restored nothing: `epoch_changed`. The fallbacks are NOT tried with the stale
  epoch; the workflow plans again from a fresh read of the placement table.
- An error answer, or the request was never sent (refused, unreachable): the task did not take
  the lease (a failed restore releases it), so try the next one. When none is left:
  `unplaced`, logged at ERROR. The tenant stays orphaned for the next run or the orphan sweep.
- 503 (still restoring) or no reply (timeout, reset): that task may hold the lease and be
  restoring. `adopt_pending`: the workflow waits and calls this Lambda again (reconcile).

Reconcile (input has "outcome": "adopt_pending") asks the pending task with a check-only adopt,
which never acquires (so a task whose restore failed and released is not made to restore
again): 200 is `adopted`; 503 (it is alive and restoring) stays `adopt_pending`; 409
WRONG_OWNER means it does not hold the lease (its restore failed, or another task holds it), so
the remaining candidates get a normal adopt as above. Any other result (no reply, refused, an
error answer) may mean the task died, and a dead task never answers WRONG_OWNER. So the
placement table decides: a live lease on the pending task stays `adopt_pending`, a live lease
on another task is `owner_changed`, and a free lease (or one expired for longer than the clock
skew margin) moves on to the remaining candidates. After RECONCILE_MAX_ATTEMPTS it stays `adopt_pending` with
`reconcile_more: false`, logged at ERROR.

Input:  {"tenant_id", "from_epoch", "from_addr" (may be null), "to_addr", "candidates"}
        (one planned adoption), or an earlier `adopt_pending` output
Output: the input plus {"outcome", "epoch", "detail", "tried", "reconcile_attempts",
        "reconcile_more"}. `to_addr` is the task that adopted it (or is still restoring it), and
        `candidates` the ones not tried yet.

Environment:
    PLACEMENT_TABLE_NAME    mtdb-dev-placement (read only)
    ADOPT_TIMEOUT_SECONDS   (default 120: the target restores the database first)
    RECONCILE_MAX_ATTEMPTS  (default 20)
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

from . import fleet
from .move_tenant import (
    ADDRESS,
    ADOPT_PENDING,
    EPOCH_CHANGED,
    OWNER_CHANGED,
    RECONCILE_MAX_ATTEMPTS,
    TENANT_ID,
    UNSETTLED,
    InvalidInput,
    _adopt,
)

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# A lease counts as free only once it ran out this long ago: expiry is judged by each caller's
# clock (same margin as plan_failover).
EXPIRY_MARGIN_MS = 3_000

ADOPTED = "adopted"
UNPLACED = "unplaced"

_OUTPUT_KEYS = ("outcome", "epoch", "detail", "tried", "reconcile_attempts", "reconcile_more")


def _check(event: dict) -> None:
    if not isinstance(event.get("tenant_id"), str) or not TENANT_ID.fullmatch(event["tenant_id"]):
        raise InvalidInput(f"invalid tenant_id: {event.get('tenant_id')!r}")
    candidates = event.get("candidates", [])
    if not isinstance(candidates, list):
        raise InvalidInput("candidates must be a list")
    for addr in [event.get("to_addr"), *candidates]:
        if not isinstance(addr, str) or not ADDRESS.fullmatch(addr):
            raise InvalidInput(f"invalid target address: {addr!r}")
    epoch = event.get("from_epoch")
    if not isinstance(epoch, int) or isinstance(epoch, bool) or epoch < 1:
        raise InvalidInput(f"invalid from_epoch: {epoch!r}")


def _finish(event: dict, attempts: int, tried: list[str]):
    max_attempts = int(os.environ.get("RECONCILE_MAX_ATTEMPTS", str(RECONCILE_MAX_ATTEMPTS)))

    def done(outcome: str, to_addr: str, candidates: list[str], new_epoch: int | None = None,
             detail: str = "") -> dict:
        more = outcome == ADOPT_PENDING and attempts < max_attempts
        out = {**event, "to_addr": to_addr, "candidates": candidates, "outcome": outcome,
               "epoch": new_epoch, "detail": detail, "tried": tried,
               "reconcile_attempts": attempts, "reconcile_more": more}
        stuck = outcome in (UNPLACED, EPOCH_CHANGED) or (outcome == ADOPT_PENDING and not more)
        (logger.error if stuck else logger.info)(json.dumps(out))
        return out

    return done


def _try_targets(event: dict, targets: list[str], done, tried: list[str],
                 failures: list[str]) -> dict:
    """Normal adopt on each target in turn until one settles it."""
    tenant_id, epoch = event["tenant_id"], event["from_epoch"]
    timeout = float(os.environ.get("ADOPT_TIMEOUT_SECONDS", "120"))
    for i, addr in enumerate(targets):
        rest = targets[i + 1:]
        tried.append(addr)
        result, value = _adopt(addr, tenant_id, epoch, timeout)
        if result == "ok":
            if value != epoch + 1:
                # Another acquire happened since the plan read the epoch; the task owns it now.
                logger.warning(json.dumps({"tenant_id": tenant_id, "expected_epoch": epoch + 1,
                                           "epoch": value}))
            return done(ADOPTED, addr, rest, value, "; ".join(failures))
        if result == "wrong_owner":
            return done(OWNER_CHANGED, addr, rest,
                        detail="; ".join([*failures, f"{addr}: another task holds the lease"]))
        if result == "epoch_mismatch":
            # Never retry the stale epoch on a fallback: the workflow replans from a new read.
            return done(EPOCH_CHANGED, addr, rest, detail="; ".join(
                [*failures, f"{addr}: EPOCH_MISMATCH (epoch {value}), replan"]))
        if result in UNSETTLED:
            return done(ADOPT_PENDING, addr, rest,
                        detail="; ".join([*failures, f"{addr}: {value}"]))
        failures.append(f"{addr}: {value}")
    return done(UNPLACED, event["to_addr"], [],
                detail="; ".join(failures) or "no target to try")


def adopt(event: dict) -> dict:
    _check(event)
    tried: list[str] = []
    done = _finish(event, 0, tried)
    return _try_targets(event, [event["to_addr"], *event.get("candidates", [])], done, tried, [])


def reconcile(event: dict) -> dict:
    _check(event)
    attempts = event.get("reconcile_attempts", 0)
    if not isinstance(attempts, int) or isinstance(attempts, bool) or attempts < 0:
        raise InvalidInput(f"invalid reconcile_attempts: {attempts!r}")
    tried = list(event.get("tried") or [])
    plan = {k: v for k, v in event.items() if k not in _OUTPUT_KEYS}
    done = _finish(plan, attempts + 1, tried)
    pending, rest = event["to_addr"], list(event.get("candidates", []))
    timeout = float(os.environ.get("ADOPT_TIMEOUT_SECONDS", "120"))

    # Check-only: never make a task whose restore failed (and released) acquire again.
    result, value = _adopt(pending, event["tenant_id"], event["from_epoch"], timeout,
                           check_only=True)
    if result == "ok":
        return done(ADOPTED, pending, rest, value, f"{pending}: finished adopting late")
    if result == "restoring":
        return done(ADOPT_PENDING, pending, rest, detail=f"reconcile: {pending}: {value}")
    if result != "wrong_owner":
        # No reply, refused or an error: the task may be dead, and then it never answers
        # WRONG_OWNER. Ask the placement table who holds the lease.
        item = fleet.placement(os.environ["PLACEMENT_TABLE_NAME"], event["tenant_id"])
        now = fleet.now_ms()
        if item is not None and not item.is_free(now, EXPIRY_MARGIN_MS):
            if item.owner_addr == pending:
                return done(ADOPT_PENDING, pending, rest,
                            detail=f"reconcile: {pending}: {value}; its lease is still live")
            return done(OWNER_CHANGED, pending, rest,
                        detail=f"reconcile: {pending}: {value}; {item.owner_addr} holds the lease")
        return _try_targets(plan, rest, done, tried,
                            [f"{pending}: {value}; its lease is free or expired"])
    # It does not hold the lease: its restore failed and released it, or another task holds
    # it. A normal adopt on the next candidates settles which (WRONG_OWNER: someone owns it).
    return _try_targets(plan, rest, done, tried,
                        [f"{pending}: does not hold the lease after restoring"])


def lambda_handler(event: dict, _context: Any = None) -> dict:
    if event.get("outcome") == ADOPT_PENDING:
        return reconcile(event)
    return adopt(event)
