"""Client for the placement table: which task owns each tenant, under which epoch, until when.

Every detail that identifies the table (name, region, endpoint, attribute names) lives in
PlacementConfig. To point the worker at the control plane's real table (CP-01), change the
config (env vars below), not this code. Worker code should only call PlacementClient methods.

Item shape (PROPOSED; the protocol still needs to be agreed with the control plane):

    tenant_id    S  partition key
    owner_task   S  current owner's task ID; absent when nobody owns the tenant
    epoch        N  +1 on every acquire; never decreases, never reset
    lease_until  N  Unix time in milliseconds; absent when released
    owner_addr   S  owner's ip:port for the router (CL-08); absent when released, or when
                    the owner didn't give one

Items are never deleted: release keeps the epoch. If the epoch were reset, a new owner could
reuse an old gen-{epoch} prefix in S3 and mix its writes with a stale owner's.

Env vars read by PlacementConfig.from_env():

    PLACEMENT_TABLE_NAME     required
    PLACEMENT_TABLE_REGION   optional, defaults to AWS_REGION
    PLACEMENT_ENDPOINT_URL   optional, e.g. http://localhost:8000 for DynamoDB Local
    PLACEMENT_KEY_ATTR, PLACEMENT_OWNER_ATTR, PLACEMENT_EPOCH_ATTR, PLACEMENT_LEASE_ATTR,
    PLACEMENT_ADDR_ATTR      optional, override attribute names if the real table differs
"""

import functools
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import boto3
from botocore.exceptions import ClientError

DEFAULT_LEASE_SECONDS = 30


@dataclass(frozen=True)
class PlacementConfig:
    table_name: str
    region: str | None = None
    endpoint_url: str | None = None
    key_attr: str = "tenant_id"
    owner_attr: str = "owner_task"
    epoch_attr: str = "epoch"
    lease_attr: str = "lease_until"
    addr_attr: str = "owner_addr"

    @classmethod
    def from_env(cls) -> "PlacementConfig":
        table_name = os.environ.get("PLACEMENT_TABLE_NAME")
        if not table_name:
            raise RuntimeError("PLACEMENT_TABLE_NAME is not set")
        defaults = cls(table_name=table_name)
        return cls(
            table_name=table_name,
            region=os.environ.get("PLACEMENT_TABLE_REGION") or os.environ.get("AWS_REGION"),
            endpoint_url=os.environ.get("PLACEMENT_ENDPOINT_URL") or None,
            key_attr=os.environ.get("PLACEMENT_KEY_ATTR", defaults.key_attr),
            owner_attr=os.environ.get("PLACEMENT_OWNER_ATTR", defaults.owner_attr),
            epoch_attr=os.environ.get("PLACEMENT_EPOCH_ATTR", defaults.epoch_attr),
            lease_attr=os.environ.get("PLACEMENT_LEASE_ATTR", defaults.lease_attr),
            addr_attr=os.environ.get("PLACEMENT_ADDR_ATTR", defaults.addr_attr),
        )


@dataclass(frozen=True)
class Lease:
    tenant_id: str
    owner_task: str
    epoch: int
    lease_until_ms: int
    owner_addr: str | None = None


class LeaseConflict(Exception):
    """Another task holds a valid lease on the tenant."""


class LeaseLost(Exception):
    """The caller no longer owns the tenant: the owner or epoch changed, or the lease expired."""


class EpochMismatch(Exception):
    """acquire_at(): the lease is free, but at another epoch than the caller expected.
    `current` is the stored epoch (0 if the tenant has none)."""

    def __init__(self, tenant_id: str, current: int) -> None:
        super().__init__(f"{tenant_id} is at epoch {current}")
        self.tenant_id = tenant_id
        self.current = current


def _is_conditional_failure(exc: ClientError) -> bool:
    return exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException"


class PlacementClient:
    """Acquire / renew / release a tenant's lease with conditional writes."""

    def __init__(
        self,
        config: PlacementConfig,
        *,
        dynamodb_client: Any = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.config = config
        self._ddb = dynamodb_client or boto3.client(
            "dynamodb", region_name=config.region, endpoint_url=config.endpoint_url
        )
        self._now_ms = clock_ms or (lambda: int(time.time() * 1000))
        # Every update below uses these three names; acquire and release also use #addr.
        # DynamoDB rejects unused names, so each call passes exactly the names it uses.
        self._names = {
            "#owner": config.owner_attr,
            "#epoch": config.epoch_attr,
            "#lease": config.lease_attr,
        }
        self._names_with_addr = {**self._names, "#addr": config.addr_attr}

    def _key(self, tenant_id: str) -> dict:
        return {self.config.key_attr: {"S": tenant_id}}

    def now_ms(self) -> int:
        """The clock leases are judged by (injectable for tests)."""
        return self._now_ms()

    def _lease_from_item(self, tenant_id: str, item: dict) -> Lease:
        c = self.config
        addr = item.get(c.addr_attr)
        return Lease(
            tenant_id=tenant_id,
            owner_task=item[c.owner_attr]["S"],
            epoch=int(item[c.epoch_attr]["N"]),
            lease_until_ms=int(item[c.lease_attr]["N"]),
            owner_addr=addr["S"] if addr else None,
        )

    def acquire(
        self,
        tenant_id: str,
        owner_task: str,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
        owner_addr: str | None = None,
    ) -> Lease:
        """Take ownership if nobody owns the tenant or the current lease has expired.

        Bumps the epoch. Records owner_addr for the router; without one, any previous
        owner's address is removed so the router never sends requests to a stale task.
        Raises LeaseConflict if another task holds a valid lease.
        """
        now = self._now_ms()
        values = {
            ":me": {"S": owner_task},
            ":until": {"N": str(now + int(lease_seconds * 1000))},
            ":one": {"N": "1"},
            ":now": {"N": str(now)},
        }
        if owner_addr:
            update = "SET #owner = :me, #lease = :until, #addr = :addr ADD #epoch :one"
            values[":addr"] = {"S": owner_addr}
        else:
            update = "SET #owner = :me, #lease = :until REMOVE #addr ADD #epoch :one"
        try:
            resp = self._ddb.update_item(
                TableName=self.config.table_name,
                Key=self._key(tenant_id),
                UpdateExpression=update,
                ConditionExpression="attribute_not_exists(#owner) OR #lease < :now",
                ExpressionAttributeNames=self._names_with_addr,
                ExpressionAttributeValues=values,
                ReturnValues="ALL_NEW",
            )
        except ClientError as exc:
            if _is_conditional_failure(exc):
                raise LeaseConflict(tenant_id) from exc
            raise
        return self._lease_from_item(tenant_id, resp["Attributes"])

    def acquire_at(
        self,
        tenant_id: str,
        owner_task: str,
        from_epoch: int,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
        owner_addr: str | None = None,
    ) -> Lease:
        """acquire(), but only while the stored epoch is still `from_epoch` (CL-06 adopt).

        One conditional write: (free OR expired) AND epoch = from_epoch, then epoch + 1. Never
        acquire on a free lease alone: if another task acquired and released after the caller
        read `from_epoch`, restoring gen-{from_epoch} would drop everything written since.

        Raises LeaseConflict if another task holds a live lease, EpochMismatch if the lease is
        free at another epoch (or the tenant has no placement item).
        """
        now = self._now_ms()
        values = {
            ":me": {"S": owner_task},
            ":until": {"N": str(now + int(lease_seconds * 1000))},
            ":one": {"N": "1"},
            ":now": {"N": str(now)},
            ":from": {"N": str(from_epoch)},
        }
        if owner_addr:
            update = "SET #owner = :me, #lease = :until, #addr = :addr ADD #epoch :one"
            values[":addr"] = {"S": owner_addr}
        else:
            update = "SET #owner = :me, #lease = :until REMOVE #addr ADD #epoch :one"
        try:
            resp = self._ddb.update_item(
                TableName=self.config.table_name,
                Key=self._key(tenant_id),
                UpdateExpression=update,
                ConditionExpression=(
                    "(attribute_not_exists(#owner) OR #lease < :now) AND #epoch = :from"
                ),
                ExpressionAttributeNames=self._names_with_addr,
                ExpressionAttributeValues=values,
                ReturnValues="ALL_NEW",
                # The item as it was, so a failure needs no second read to say why.
                ReturnValuesOnConditionCheckFailure="ALL_OLD",
            )
        except ClientError as exc:
            if not _is_conditional_failure(exc):
                raise
            old = exc.response.get("Item")
            if old is None:  # not every DynamoDB implementation returns it: read instead
                old = self._ddb.get_item(
                    TableName=self.config.table_name, Key=self._key(tenant_id), ConsistentRead=True
                ).get("Item") or {}
            c = self.config
            owner = old.get(c.owner_attr)
            lease_until = int(old[c.lease_attr]["N"]) if c.lease_attr in old else 0
            if owner and lease_until >= now:
                raise LeaseConflict(tenant_id) from exc
            current = int(old[c.epoch_attr]["N"]) if c.epoch_attr in old else 0
            raise EpochMismatch(tenant_id, current) from exc
        return self._lease_from_item(tenant_id, resp["Attributes"])

    def renew(
        self, lease: Lease, lease_seconds: float = DEFAULT_LEASE_SECONDS
    ) -> Lease:
        """Extend a lease the caller still holds. Raises LeaseLost otherwise.

        An expired lease can't be renewed: another task may already have been told it's free.
        Call acquire() instead, which bumps the epoch.
        """
        now = self._now_ms()
        try:
            resp = self._ddb.update_item(
                TableName=self.config.table_name,
                Key=self._key(lease.tenant_id),
                UpdateExpression="SET #lease = :until",
                ConditionExpression="#owner = :me AND #epoch = :epoch AND #lease >= :now",
                ExpressionAttributeNames=self._names,
                ExpressionAttributeValues={
                    ":me": {"S": lease.owner_task},
                    ":epoch": {"N": str(lease.epoch)},
                    ":until": {"N": str(now + int(lease_seconds * 1000))},
                    ":now": {"N": str(now)},
                },
                ReturnValues="ALL_NEW",
            )
        except ClientError as exc:
            if _is_conditional_failure(exc):
                raise LeaseLost(lease.tenant_id) from exc
            raise
        return self._lease_from_item(lease.tenant_id, resp["Attributes"])

    def release(self, lease: Lease) -> None:
        """Give up ownership. Keeps the item and its epoch. Raises LeaseLost if not the owner."""
        try:
            self._ddb.update_item(
                TableName=self.config.table_name,
                Key=self._key(lease.tenant_id),
                UpdateExpression="REMOVE #owner, #lease, #addr",
                ConditionExpression="#owner = :me AND #epoch = :epoch",
                ExpressionAttributeNames=self._names_with_addr,
                ExpressionAttributeValues={
                    ":me": {"S": lease.owner_task},
                    ":epoch": {"N": str(lease.epoch)},
                },
            )
        except ClientError as exc:
            if _is_conditional_failure(exc):
                raise LeaseLost(lease.tenant_id) from exc
            raise

    def get(self, tenant_id: str) -> Lease | None:
        """Current owner's lease (strongly consistent read), or None if nobody owns the tenant.

        The returned lease may already be expired; use holds() to check validity.
        """
        resp = self._ddb.get_item(
            TableName=self.config.table_name,
            Key=self._key(tenant_id),
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not item or self.config.owner_attr not in item:
            return None
        return self._lease_from_item(tenant_id, item)

    def holds(self, lease: Lease) -> bool:
        """True if `lease` is still the current, unexpired lease. The per-request guard."""
        current = self.get(lease.tenant_id)
        return (
            current is not None
            and current.owner_task == lease.owner_task
            and current.epoch == lease.epoch
            and current.lease_until_ms >= self._now_ms()
        )


@functools.cache
def get_placement_client() -> PlacementClient:
    """Process-wide client built from env vars. The one place worker code gets a client."""
    return PlacementClient(PlacementConfig.from_env())
