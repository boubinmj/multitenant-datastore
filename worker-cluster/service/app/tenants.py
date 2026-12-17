"""Client for the tenants table: each tenant's status (ACTIVE, SUSPENDED, ...).

The control plane owns this table. Like placement.py, everything that identifies the table
comes from TenantsConfig, so pointing at the real table means changing env vars only.

    TENANTS_TABLE_NAME     required
    TENANTS_TABLE_REGION   optional, defaults to AWS_REGION
    TENANTS_ENDPOINT_URL   optional, e.g. http://localhost:8000 for DynamoDB Local
    TENANTS_KEY_ATTR, TENANTS_STATUS_ATTR, TENANTS_KMS_KEY_ATTR, TENANTS_SCHEMA_VER_ATTR,
    TENANTS_UPDATED_AT_ATTR
                           optional, override attribute names if the real table differs

The KMS key attribute (default `kms_key_arn`) is optional per item. When present, the
tenant's backups are encrypted with that key (see replication.py).

The worker's only write is `schema_ver` (+ `updated_at`) after a migration (CL-11), and only
forward: see record_schema_ver.
"""

import functools
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import boto3
from botocore.exceptions import ClientError

ACTIVE = "ACTIVE"
DELETING = "DELETING"
DELETED = "DELETED"
# A tenant in one of these is going away: never take it on, and DELETE /tenants/{id} may drop it.
BEING_DELETED = frozenset({DELETING, DELETED})


@dataclass(frozen=True)
class TenantsConfig:
    table_name: str
    region: str | None = None
    endpoint_url: str | None = None
    key_attr: str = "tenant_id"
    status_attr: str = "status"
    kms_key_attr: str = "kms_key_arn"
    schema_ver_attr: str = "schema_ver"
    updated_at_attr: str = "updated_at"

    @classmethod
    def from_env(cls) -> "TenantsConfig":
        table_name = os.environ.get("TENANTS_TABLE_NAME")
        if not table_name:
            raise RuntimeError("TENANTS_TABLE_NAME is not set")
        defaults = cls(table_name=table_name)
        return cls(
            table_name=table_name,
            region=os.environ.get("TENANTS_TABLE_REGION") or os.environ.get("AWS_REGION"),
            endpoint_url=os.environ.get("TENANTS_ENDPOINT_URL") or None,
            key_attr=os.environ.get("TENANTS_KEY_ATTR", defaults.key_attr),
            status_attr=os.environ.get("TENANTS_STATUS_ATTR", defaults.status_attr),
            kms_key_attr=os.environ.get("TENANTS_KMS_KEY_ATTR", defaults.kms_key_attr),
            schema_ver_attr=os.environ.get("TENANTS_SCHEMA_VER_ATTR", defaults.schema_ver_attr),
            updated_at_attr=os.environ.get("TENANTS_UPDATED_AT_ATTR", defaults.updated_at_attr),
        )


class TenantCatalog:
    def __init__(self, config: TenantsConfig, *, dynamodb_client: Any = None) -> None:
        self.config = config
        self._ddb = dynamodb_client or boto3.client(
            "dynamodb", region_name=config.region, endpoint_url=config.endpoint_url
        )

    def _key(self, tenant_id: str) -> dict:
        return {self.config.key_attr: {"S": tenant_id}}

    def _get(self, tenant_id: str) -> dict:
        resp = self._ddb.get_item(
            TableName=self.config.table_name,
            Key=self._key(tenant_id),
            ConsistentRead=True,
        )
        return resp.get("Item") or {}

    def get_status(self, tenant_id: str) -> str | None:
        """The tenant's status, or None if the tenant isn't in the catalog."""
        status = self._get(tenant_id).get(self.config.status_attr)
        return status["S"] if status else None

    def kms_key_id(self, tenant_id: str) -> str | None:
        """The tenant's own KMS key ARN for backups (set by the control plane's CP-05
        provision workflow before it calls POST /tenants/{id}), or None if it has none."""
        key = self._get(tenant_id).get(self.config.kms_key_attr)
        return key["S"] if key else None

    def record_schema_ver(self, tenant_id: str, schema_ver: int) -> bool:
        """Copy a migrated tenant's version (CL-11) to `schema_ver`, only moving it forward and
        never creating a row. True if it was written; False if the row already says
        `schema_ver` or more, or the tenant has no row. Other errors propagate."""
        c = self.config
        try:
            self._ddb.update_item(
                TableName=c.table_name,
                Key=self._key(tenant_id),
                UpdateExpression="SET #ver = :ver, #upd = :now",
                ConditionExpression=(
                    "attribute_exists(#key) AND (attribute_not_exists(#ver) OR #ver < :ver)"
                ),
                ExpressionAttributeNames={
                    "#key": c.key_attr,
                    "#ver": c.schema_ver_attr,
                    "#upd": c.updated_at_attr,
                },
                ExpressionAttributeValues={
                    ":ver": {"N": str(schema_ver)},
                    ":now": {"S": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")},
                },
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return False
            raise
        return True


@functools.cache
def get_tenant_catalog() -> TenantCatalog:
    """Process-wide catalog built from env vars. The one place worker code gets a catalog."""
    return TenantCatalog(TenantsConfig.from_env())
