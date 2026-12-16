"""CP-07: what the placement controller reads. ECS for the running worker tasks, the placement
table for who owns what, the tenants table for status. No writes here.

Shared by `assign`, `plan_rebalance` and `plan_failover` (CP-08), which run OUTSIDE the worker VPC (the VPC has no ECS
endpoint). The attribute names are copied from control_plane/placement_table.py and
tenants_table.py; tests/test_placement_lambdas.py checks that they match.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import boto3

TENANT_KEY = "tenant_id"
OWNER_TASK = "owner_task"
EPOCH = "epoch"
LEASE_UNTIL = "lease_until"
OWNER_ADDR = "owner_addr"
STATUS = "status"

# BatchGetItem takes at most 100 keys.
BATCH_GET_MAX_KEYS = 100


@dataclass
class Aws:
    dynamodb: Any
    ecs: Any
    stepfunctions: Any = None


aws: Aws | None = None  # built on first use; tests swap in their own


def clients() -> Aws:
    global aws
    if aws is None:
        aws = Aws(
            dynamodb=boto3.client("dynamodb"),
            ecs=boto3.client("ecs"),
            stepfunctions=boto3.client("stepfunctions"),
        )
    return aws


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class Lease:
    """A live lease from the placement table."""

    tenant_id: str
    owner_task: str
    owner_addr: str
    epoch: int
    lease_until: int


# ---- ECS --------------------------------------------------------------------------------


def running_task_addresses(cluster: str, service: str, port: int) -> list[str]:
    """`ip:port` of every RUNNING task of the service (awsvpc: one private IP per task)."""
    ecs = clients().ecs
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


# ---- placement table --------------------------------------------------------------------


def _lease(item: dict, now: int) -> Lease | None:
    """The item as a Lease if it is owned, has an address and has not expired."""
    if OWNER_TASK not in item or OWNER_ADDR not in item or LEASE_UNTIL not in item:
        return None
    until = int(item[LEASE_UNTIL]["N"])
    if until < now:
        return None
    return Lease(
        tenant_id=item[TENANT_KEY]["S"],
        owner_task=item[OWNER_TASK]["S"],
        owner_addr=item[OWNER_ADDR]["S"],
        epoch=int(item.get(EPOCH, {"N": "0"})["N"]),
        lease_until=until,
    )


def live_lease(table: str, tenant_id: str, now: int) -> Lease | None:
    """The tenant's live lease, if any (strongly consistent read)."""
    item = clients().dynamodb.get_item(
        TableName=table, Key={TENANT_KEY: {"S": tenant_id}}, ConsistentRead=True
    ).get("Item")
    return _lease(item, now) if item else None


def live_leases(table: str, now: int) -> list[Lease]:
    """Every live lease. One Scan with a filter; fine for a class-sized fleet.

    A sparse ByOwner index on `owner_task` would avoid the Scan later (placement-table.md, Q4).
    """
    kwargs: dict = {
        "TableName": table,
        "ConsistentRead": True,
        "FilterExpression": "attribute_exists(#a) AND attribute_exists(#o) AND #l >= :now",
        "ExpressionAttributeNames": {"#a": OWNER_ADDR, "#o": OWNER_TASK, "#l": LEASE_UNTIL},
        "ExpressionAttributeValues": {":now": {"N": str(now)}},
    }
    out: list[Lease] = []
    while True:
        page = clients().dynamodb.scan(**kwargs)
        for item in page.get("Items", []):
            lease = _lease(item, now)
            if lease:
                out.append(lease)
        if "LastEvaluatedKey" not in page:
            return sorted(out, key=lambda lease: lease.tenant_id)
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


@dataclass(frozen=True)
class Placement:
    """One placement-table item as it is now, live or not (CP-08 failover reads all of them)."""

    tenant_id: str
    epoch: int | None  # None: never acquired
    owner_task: str | None  # None: released (or never owned)
    owner_addr: str | None
    lease_until: int | None

    def is_free(self, now: int, margin_ms: int = 0) -> bool:
        """No owner, or the lease ran out more than `margin_ms` ago (clock skew)."""
        return self.owner_task is None or self.lease_until is None or (
            self.lease_until + margin_ms < now
        )


def _placement(item: dict) -> Placement:
    return Placement(
        tenant_id=item[TENANT_KEY]["S"],
        epoch=int(item[EPOCH]["N"]) if EPOCH in item else None,
        owner_task=item[OWNER_TASK]["S"] if OWNER_TASK in item else None,
        owner_addr=item[OWNER_ADDR]["S"] if OWNER_ADDR in item else None,
        lease_until=int(item[LEASE_UNTIL]["N"]) if LEASE_UNTIL in item else None,
    )


def placement(table: str, tenant_id: str) -> Placement | None:
    """The tenant's placement item as it is now, live or not (strongly consistent read)."""
    item = clients().dynamodb.get_item(
        TableName=table, Key={TENANT_KEY: {"S": tenant_id}}, ConsistentRead=True
    ).get("Item")
    return _placement(item) if item else None


def placements(table: str) -> list[Placement]:
    """Every placement item, owned or not, live or expired (consistent Scan)."""
    kwargs: dict = {"TableName": table, "ConsistentRead": True}
    out: list[Placement] = []
    while True:
        page = clients().dynamodb.scan(**kwargs)
        out.extend(_placement(item) for item in page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return sorted(out, key=lambda p: p.tenant_id)
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


# ---- tenants table ----------------------------------------------------------------------


def tenant_statuses(table: str, tenant_ids: list[str]) -> dict[str, str]:
    """tenant_id -> status for the ids that have a row (consistent BatchGetItem)."""
    dynamodb = clients().dynamodb
    out: dict[str, str] = {}
    ids = sorted(set(tenant_ids))
    for i in range(0, len(ids), BATCH_GET_MAX_KEYS):
        request = {
            table: {
                "Keys": [{TENANT_KEY: {"S": t}} for t in ids[i : i + BATCH_GET_MAX_KEYS]],
                "ProjectionExpression": "#t, #s",
                "ExpressionAttributeNames": {"#t": TENANT_KEY, "#s": STATUS},
                "ConsistentRead": True,
            }
        }
        for _ in range(10):  # UnprocessedKeys under throttling; on-demand rarely needs this
            page = dynamodb.batch_get_item(RequestItems=request)
            for item in page.get("Responses", {}).get(table, []):
                if STATUS in item:
                    out[item[TENANT_KEY]["S"]] = item[STATUS]["S"]
            request = page.get("UnprocessedKeys") or {}
            if not request:
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("tenants table kept returning UnprocessedKeys")
    return out
