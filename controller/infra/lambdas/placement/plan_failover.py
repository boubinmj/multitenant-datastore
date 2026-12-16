"""CP-08 failover, step 1: find the tenants that lost their owner and choose new owners.

First state of the failover workflow, which an EventBridge rule starts whenever a worker task
of the service stops. Runs OUTSIDE the VPC (ECS and DynamoDB APIs). Writes nothing.

The run does not trust the stop event to say which tenants were affected: a task that shut
down cleanly released its leases (the item no longer names it), and two tasks can stop close
together. Instead it sweeps the placement table each time:

- An item whose tenant should be placed (ACTIVE or SUSPENDED) and that has no live lease, or a
  lease that has expired, is **orphaned**: it gets new owners to try.
- A live lease held by an address that is not a RUNNING task is **held by a stopped task**. Its
  lease runs out within LEASE_SECONDS (a task that is still stopping may also release it), and
  no other task can acquire before then. So the run waits until the latest such lease has
  expired (plus a margin for clock skew) and plans again. This is the issue's "once leases
  expire".
- A live lease on a RUNNING task is healthy and left alone.
- PROVISIONING and DELETING tenants belong to their workflows (CP-05, CP-06) and DELETED ones
  need no owner; an item that was never acquired (no epoch) is left to provisioning.

Each orphan goes to the least-loaded running task, counting the orphans already given out
(policy.assign_orphans), with fallbacks if that task answers with an error.

Rounds: after every round of adoptions the workflow calls this again, which re-reads the
placement table. A tenant whose adopt hit EPOCH_MISMATCH (the lease moved on to a newer epoch
since this read), was left `unplaced`, or whose new owner died, shows up again as orphaned (or
held) and is planned from its current epoch. After MAX_ROUNDS rounds of adoptions the plan
stops adopting and lists what is left in `still_orphaned` (logged at ERROR), so a tenant every
task refuses can't loop forever.

Input: the workflow's state: {"trigger": {...the stop event's task_arn and time...},
        "passes": n, "rounds": n, "results": [...the last round's adoptions...]} (all but
        trigger absent on the first call)
Output: {"trigger", "passes", "rounds", "wait_seconds", "adoptions": [{"tenant_id",
         "from_epoch", "from_addr", "to_addr", "candidates"}], "held_by_stopped": [...],
         "never_placed": [...], "still_orphaned": [...], "last_results": [...], "load": {...}}
    `wait_seconds` > 0 means: wait that long, then call this again (adoptions is empty then).
    After MAX_PASSES waits it plans with what is orphaned by then and lists the rest in
    `held_by_stopped` (they are left for the next run or the orphan sweep, CP-09).

Raises NoWorkerAvailable when there are orphans but no running task (the workflow retries).

Environment:
    PLACEMENT_TABLE_NAME, TENANTS_TABLE_NAME
    WORKER_CLUSTER_NAME, WORKER_SERVICE_NAME, WORKER_PORT
"""

from __future__ import annotations

import json
import logging
import math
import os
from collections import Counter
from typing import Any

from . import fleet, policy

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# tenants_table statuses whose data lives on a worker task and so need an owner.
NEEDS_OWNER = ("ACTIVE", "SUSPENDED")
# Wait this long past a stopped task's lease_until before planning: expiry is judged by each
# caller's clock, and the workers allow ~2 s of skew (placement-table.md, LEASE_SAFETY_MARGIN).
EXPIRY_MARGIN_MS = 3_000
# Waits for leases held by stopped tasks before planning without them. A lease is 30 s, so
# more than one wait only happens while a task keeps renewing (it is stopping, not stopped).
MAX_PASSES = 10
# Rounds of adoptions per run (each followed by a fresh plan).
MAX_ROUNDS = 3


class NoWorkerAvailable(Exception):
    """Orphaned tenants but no running worker task to adopt them (retryable)."""


def lambda_handler(event: dict, _context: Any = None) -> dict:
    event = event or {}
    passes = event.get("passes", 0)
    rounds = event.get("rounds", 0)
    for name, value in (("passes", passes), ("rounds", rounds)):
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f"invalid {name}: {value!r}")

    placement_table = os.environ["PLACEMENT_TABLE_NAME"]
    now = fleet.now_ms()
    tasks = fleet.running_task_addresses(
        os.environ["WORKER_CLUSTER_NAME"],
        os.environ["WORKER_SERVICE_NAME"],
        int(os.environ.get("WORKER_PORT", "8080")),
    )
    running = set(tasks)
    items = fleet.placements(placement_table)
    statuses = fleet.tenant_statuses(
        os.environ["TENANTS_TABLE_NAME"], [p.tenant_id for p in items]
    )

    load: Counter = Counter()
    orphans: list[fleet.Placement] = []
    held: list[fleet.Placement] = []
    never_placed: list[str] = []
    for p in items:
        live = p.owner_task is not None and p.lease_until is not None and p.lease_until >= now
        if live and p.owner_addr in running:
            load[p.owner_addr] += 1  # healthy; counts as load wherever its status
            continue
        if statuses.get(p.tenant_id) not in NEEDS_OWNER:
            continue
        if live:
            held.append(p)
        elif p.epoch is None or p.epoch < 1:
            never_placed.append(p.tenant_id)
        else:
            orphans.append(p)

    result: dict = {
        "trigger": event.get("trigger"),
        "passes": passes,
        "rounds": rounds,
        "wait_seconds": 0,
        "adoptions": [],
        "held_by_stopped": [p.tenant_id for p in held],
        "never_placed": never_placed,
        "still_orphaned": [],
        "last_results": event.get("results") or [],
        "load": {addr: load[addr] for addr in tasks},
    }

    if held and passes < MAX_PASSES:
        latest = max(p.lease_until for p in held)
        result["wait_seconds"] = max(1, math.ceil((latest + EXPIRY_MARGIN_MS - now) / 1000))
        result["passes"] = passes + 1
        logger.info(json.dumps(result))
        return result

    if orphans and rounds >= MAX_ROUNDS:
        result["still_orphaned"] = [p.tenant_id for p in orphans]
        logger.error(json.dumps(result))
        return result

    if orphans and not tasks:
        logger.warning(json.dumps({**result, "orphans": [p.tenant_id for p in orphans]}))
        raise NoWorkerAvailable(f"{len(orphans)} orphaned tenants and no running worker task")

    by_id = {p.tenant_id: p for p in orphans}
    targets = policy.assign_orphans(tasks, load, list(by_id))
    result["adoptions"] = [
        {
            "tenant_id": tenant_id,
            "from_epoch": by_id[tenant_id].epoch,
            "from_addr": by_id[tenant_id].owner_addr,  # last known owner, for the logs
            "to_addr": ranked[0],
            "candidates": ranked[1:],
        }
        for tenant_id, ranked in targets.items()
    ]
    if result["adoptions"]:
        result["rounds"] = rounds + 1
    log = logger.error if held else logger.info  # held after MAX_PASSES: someone must look
    log(json.dumps(result))
    return result
