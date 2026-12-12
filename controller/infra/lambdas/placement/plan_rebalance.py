"""CP-07 rebalance, step 1: decide which tenants to move. First state of the rebalance workflow.

Runs OUTSIDE the VPC (ECS, DynamoDB and Step Functions APIs). Writes nothing.

1. If another run of the rebalance workflow is still going, plan nothing (two runs at once
   could move the same tenant twice).
2. Read the running worker tasks (ECS), the live leases (placement table) and the status of
   every owned tenant (tenants table).
3. policy.plan_moves: from the busiest task to the idlest, only ACTIVE tenants, at most
   `max_moves`, only while the gap is at least `threshold`.

Leases held by an address that is not a running task are ignored: their tenants come back
when those leases expire and failover (CP-08) reassigns them.

Input: {"input": <the workflow's input>, "execution_id": "<this run's execution ARN>"}
    where the workflow's input takes, all optional: {"dry_run": false, "max_moves": 3,
    "threshold": 2}
Output: {"dry_run", "skipped": null | "<reason>", "moves": [{"tenant_id", "from_addr",
         "from_task", "from_epoch", "to_addr"}], "load": {...}, "load_after": {...}}

Environment:
    PLACEMENT_TABLE_NAME, TENANTS_TABLE_NAME
    WORKER_CLUSTER_NAME, WORKER_SERVICE_NAME, WORKER_PORT
    REBALANCE_STATE_MACHINE_ARN   this workflow (to see whether another run is going)
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any

from . import fleet, policy

logger = logging.getLogger()
logger.setLevel(logging.INFO)

ACTIVE = "ACTIVE"  # tenants_table.ACTIVE: only serving tenants move
MAX_MOVES_LIMIT = 20


def _int(event: dict, key: str, default: int, low: int, high: int) -> int:
    value = event.get(key, default)
    if not isinstance(value, int) or isinstance(value, bool) or not low <= value <= high:
        raise ValueError(f"{key} must be an integer from {low} to {high}")
    return value


def other_run_in_progress(state_machine_arn: str | None, execution_id: str | None) -> bool:
    if not state_machine_arn:
        return False
    page = fleet.clients().stepfunctions.list_executions(
        stateMachineArn=state_machine_arn, statusFilter="RUNNING", maxResults=10
    )
    return any(e["executionArn"] != execution_id for e in page.get("executions", []))


def lambda_handler(event: dict, _context: Any = None) -> dict:
    event = event or {}
    options = event.get("input") or {}
    if not isinstance(options, dict):
        raise ValueError("the workflow input must be a JSON object")
    dry_run = options.get("dry_run", False) is True
    max_moves = _int(options, "max_moves", policy.DEFAULT_MAX_MOVES, 0, MAX_MOVES_LIMIT)
    threshold = _int(options, "threshold", policy.DEFAULT_THRESHOLD, 2, 1000)

    result: dict = {"dry_run": dry_run, "skipped": None, "moves": [], "load": {},
                    "load_after": {}}
    if other_run_in_progress(
        os.environ.get("REBALANCE_STATE_MACHINE_ARN"), event.get("execution_id")
    ):
        result["skipped"] = "another rebalance run is in progress"
        logger.info(json.dumps(result))
        return result

    placement_table = os.environ["PLACEMENT_TABLE_NAME"]
    now = fleet.now_ms()
    tasks = fleet.running_task_addresses(
        os.environ["WORKER_CLUSTER_NAME"],
        os.environ["WORKER_SERVICE_NAME"],
        int(os.environ.get("WORKER_PORT", "8080")),
    )
    running = set(tasks)
    leases = {x.tenant_id: x for x in fleet.live_leases(placement_table, now)
              if x.owner_addr in running}

    owned: dict[str, list[str]] = {addr: [] for addr in tasks}
    for lease in leases.values():
        owned[lease.owner_addr].append(lease.tenant_id)

    statuses = fleet.tenant_statuses(os.environ["TENANTS_TABLE_NAME"], list(leases))
    movable = {t for t, s in statuses.items() if s == ACTIVE}

    moves = policy.plan_moves(tasks, owned, movable, threshold=threshold, max_moves=max_moves)
    result["load"] = {addr: len(owned[addr]) for addr in tasks}
    result["load_after"] = policy.load_after(tasks, owned, moves)
    result["moves"] = [
        {
            "tenant_id": m.tenant_id,
            "from_addr": m.from_addr,
            "from_task": leases[m.tenant_id].owner_task,
            "from_epoch": leases[m.tenant_id].epoch,
            "to_addr": m.to_addr,
        }
        for m in moves
    ]
    logger.info(json.dumps(result))
    return result
