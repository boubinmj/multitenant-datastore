"""CP-07 assign: choose which worker task should own a new tenant.

The provision workflow's `PickOwner` step (CP-05) invokes this Lambda. Runs OUTSIDE the VPC
(it calls the ECS and DynamoDB APIs). Returns an ordered list of worker addresses for
`create_db` to try:

1. The tenant's current owner, if the placement table shows a live lease. A retried provision
   then goes back to the task that already holds the tenant instead of placing it twice.
2. Every RUNNING task of the worker service, least loaded first (policy.rank_for_new_tenant).

This step only chooses. The chosen worker takes the lease itself on `POST /tenants/{id}`, so
all placement writes stay the conditional writes of the lease protocol (placement-table.md).

Input:  {"tenant_id": "acme-corp"}
Output: {"candidates": ["10.0.1.23:8080", ...], "current_owner": "10.0.1.23:8080" | null,
         "load": {"10.0.1.23:8080": 4, ...}}

Environment:
    PLACEMENT_TABLE_NAME   mtdb-dev-placement
    WORKER_CLUSTER_NAME    ECS cluster of the worker service
    WORKER_SERVICE_NAME    ECS service of the workers
    WORKER_PORT            worker API port (8080)
"""

from __future__ import annotations

import json
import logging
import os
from collections import Counter
from typing import Any

from . import fleet, policy

logger = logging.getLogger()
logger.setLevel(logging.INFO)


class NoWorkerAvailable(Exception):
    """No running worker task and no live owner: nothing to place the tenant on (retryable)."""


def lambda_handler(event: dict, _context: Any = None) -> dict:
    tenant_id = event["tenant_id"]
    table = os.environ["PLACEMENT_TABLE_NAME"]
    now = fleet.now_ms()

    lease = fleet.live_lease(table, tenant_id, now)
    owner = lease.owner_addr if lease else None
    tasks = fleet.running_task_addresses(
        os.environ["WORKER_CLUSTER_NAME"],
        os.environ["WORKER_SERVICE_NAME"],
        int(os.environ.get("WORKER_PORT", "8080")),
    )
    load = Counter(x.owner_addr for x in fleet.live_leases(table, now)) if tasks else Counter()
    ranked = policy.rank_for_new_tenant(tasks, load)

    candidates = ([owner] if owner else []) + [a for a in ranked if a != owner]
    loads = {a: load[a] for a in ranked}
    logger.info(json.dumps({"tenant_id": tenant_id, "current_owner": owner,
                            "candidates": candidates, "load": loads}))
    if not candidates:
        raise NoWorkerAvailable("no running worker task to place the tenant on")
    return {"candidates": candidates, "current_owner": owner, "load": loads}
