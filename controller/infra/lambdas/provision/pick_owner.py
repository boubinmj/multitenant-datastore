"""CP-05 provision step: choose which worker task should own a new tenant.

Runs OUTSIDE the VPC (it calls the ECS and DynamoDB APIs; the worker VPC has no ECS endpoint).
Returns an ordered list of worker addresses (`ip:port`) for `create_db` to try:

1. The tenant's current owner, if the placement table shows a live lease. A retried provision
   then goes back to the task that already holds the tenant instead of placing it twice.
2. Every RUNNING task of the worker service, least loaded first (fewest live leases in the
   placement table, then by address so the order is stable).

STAND-IN for the CP-07 placement controller: this is the "assign" half of CP-07 with the
simplest policy that matches its done-when (least-loaded task). The worker still takes the
lease itself on `POST /tenants/{id}` (placement-table.md, open question 1), so this step only
chooses; it never writes the placement table.

Input:  {"tenant_id": "acme-corp"}
Output: {"candidates": ["10.0.1.23:8080", ...], "current_owner": "10.0.1.23:8080" | null}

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
import time
from collections import Counter
from dataclasses import dataclass
from typing import Any

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Copied from control_plane/placement_table.py (checked by tests/test_provision_lambdas.py).
TENANT_KEY = "tenant_id"
OWNER_TASK = "owner_task"
LEASE_UNTIL = "lease_until"
OWNER_ADDR = "owner_addr"


class NoWorkerAvailable(Exception):
    """No running worker task and no live owner: nothing to place the tenant on (retryable)."""


@dataclass
class Aws:
    dynamodb: Any
    ecs: Any


def _clients() -> Aws:
    return Aws(dynamodb=boto3.client("dynamodb"), ecs=boto3.client("ecs"))


aws: Aws | None = None  # built on first use; tests swap in their own


def _aws() -> Aws:
    global aws
    if aws is None:
        aws = _clients()
    return aws


def _now_ms() -> int:
    return int(time.time() * 1000)


def running_task_addresses(cluster: str, service: str, port: int) -> list[str]:
    """`ip:port` of every RUNNING task of the service (awsvpc: one private IP per task)."""
    ecs = _aws().ecs
    arns: list[str] = []
    token = None
    while True:
        kwargs = {"cluster": cluster, "serviceName": service, "desiredStatus": "RUNNING"}
        if token:
            kwargs["nextToken"] = token
        page = ecs.list_tasks(**kwargs)
        arns.extend(page.get("taskArns", []))
        token = page.get("nextToken")
        if not token:
            break

    addresses = []
    for i in range(0, len(arns), 100):  # DescribeTasks takes at most 100 tasks
        for task in ecs.describe_tasks(cluster=cluster, tasks=arns[i : i + 100])["tasks"]:
            if task.get("lastStatus") != "RUNNING":
                continue
            ip = _private_ip(task)
            if ip:
                addresses.append(f"{ip}:{port}")
    return sorted(set(addresses))


def _private_ip(task: dict) -> str | None:
    for container in task.get("containers", []):
        for eni in container.get("networkInterfaces", []):
            if eni.get("privateIpv4Address"):
                return eni["privateIpv4Address"]
    for attachment in task.get("attachments", []):
        for detail in attachment.get("details", []):
            if detail.get("name") == "privateIPv4Address" and detail.get("value"):
                return detail["value"]
    return None


def current_owner(table: str, tenant_id: str, now_ms: int) -> str | None:
    """The owner's address if the tenant has a live lease (strongly consistent read)."""
    item = _aws().dynamodb.get_item(
        TableName=table, Key={TENANT_KEY: {"S": tenant_id}}, ConsistentRead=True
    ).get("Item")
    if not item or OWNER_TASK not in item or OWNER_ADDR not in item:
        return None
    if int(item.get(LEASE_UNTIL, {"N": "0"})["N"]) < now_ms:
        return None
    return item[OWNER_ADDR]["S"]


def live_leases_per_address(table: str, now_ms: int) -> Counter:
    """How many tenants each address owns right now. One Scan; fine for a class-sized fleet.

    CP-07 can replace this with a counter or a sparse ByOwner index (placement-table.md, Q4).
    """
    counts: Counter = Counter()
    kwargs: dict = {
        "TableName": table,
        "ProjectionExpression": "#a, #l",
        "ExpressionAttributeNames": {"#a": OWNER_ADDR, "#l": LEASE_UNTIL},
        "FilterExpression": "attribute_exists(#a) AND #l >= :now",
        "ExpressionAttributeValues": {":now": {"N": str(now_ms)}},
    }
    while True:
        page = _aws().dynamodb.scan(**kwargs)
        for item in page.get("Items", []):
            counts[item[OWNER_ADDR]["S"]] += 1
        if "LastEvaluatedKey" not in page:
            return counts
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def lambda_handler(event: dict, _context: Any = None) -> dict:
    tenant_id = event["tenant_id"]
    table = os.environ["PLACEMENT_TABLE_NAME"]
    now = _now_ms()

    owner = current_owner(table, tenant_id, now)
    tasks = running_task_addresses(
        os.environ["WORKER_CLUSTER_NAME"],
        os.environ["WORKER_SERVICE_NAME"],
        int(os.environ.get("WORKER_PORT", "8080")),
    )
    load = live_leases_per_address(table, now) if tasks else Counter()
    ranked = sorted(tasks, key=lambda addr: (load[addr], addr))

    candidates = ([owner] if owner else []) + [a for a in ranked if a != owner]
    logger.info(
        json.dumps(
            {"tenant_id": tenant_id, "current_owner": owner, "candidates": candidates,
             "load": {a: load[a] for a in ranked}}
        )
    )
    if not candidates:
        raise NoWorkerAvailable("no running worker task to place the tenant on")
    return {"candidates": candidates, "current_owner": owner}
