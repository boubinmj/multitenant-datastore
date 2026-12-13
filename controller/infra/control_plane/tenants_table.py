"""CP-02: the tenants table (`mtdb-dev-tenants`), the authoritative tenant catalog.

One item per tenant, keyed by `tenant_id`. DynamoDB only knows about the key attributes
(`tenant_id`, plus `status` for the ByStatus index); the rest of the item shape is an
application contract, written down here and in docs/interfaces/tenants-table.md.

Who uses it:
- CP-04 tenant API Lambda: creates items, changes `status`, edits `quota`.
- ID-03 authorizer: reads `status` (only ACTIVE tenants get through).
- ID-07 usage plans: read `quota` (requests_per_sec, burst, requests_per_day).
- Worker cluster (CL-04 guards): reads `status`.
"""

from aws_cdk import CfnOutput, RemovalPolicy
from aws_cdk import aws_dynamodb as dynamodb
from constructs import Construct

# Fixed name: the edge (authorizer, tenant_usage) and the worker cluster already refer to it.
TENANTS_TABLE_NAME = "mtdb-dev-tenants"

TENANT_KEY = "tenant_id"
STATUS_KEY = "status"

# GSI for "list tenants in status X" (sweeps, failover, console filters), sorted by tenant_id.
STATUS_INDEX_NAME = "ByStatus"

# ---- Item contract ----------------------------------------------------------------------

PROVISIONING = "PROVISIONING"
ACTIVE = "ACTIVE"
SUSPENDED = "SUSPENDED"
DELETING = "DELETING"
DELETED = "DELETED"

STATUSES = (PROVISIONING, ACTIVE, SUSPENDED, DELETING, DELETED)

# Allowed status changes. Writers should make them with a conditional update on the old status.
TRANSITIONS: dict[str, frozenset[str]] = {
    PROVISIONING: frozenset({ACTIVE, DELETING}),  # DELETING: give up on a failed provision
    ACTIVE: frozenset({SUSPENDED, DELETING}),
    SUSPENDED: frozenset({ACTIVE, DELETING}),
    DELETING: frozenset({DELETED}),
    DELETED: frozenset(),
}

# Quota keys the edge reads today (ID-07), with the defaults CP-04 fills in.
DEFAULT_QUOTA = {"requests_per_sec": 10, "burst": 20, "requests_per_day": 100_000}

# Every attribute of a tenant item: name -> (DynamoDB type, required).
ITEM_ATTRIBUTES: dict[str, tuple[str, bool]] = {
    "tenant_id": ("S", True),
    "status": ("S", True),
    "schema_ver": ("N", True),
    "quota": ("M", True),
    "kms_key_arn": ("S", False),  # set by the provision workflow (CP-05) once the key exists
    "created_at": ("S", True),
    "updated_at": ("S", True),
}


def can_transition(old: str, new: str) -> bool:
    return new in TRANSITIONS.get(old, frozenset())


class TenantsTable(Construct):
    """The tenants table, its ByStatus index and its name/ARN outputs."""

    def __init__(self, scope: Construct, construct_id: str) -> None:
        super().__init__(scope, construct_id)

        self.table = dynamodb.Table(
            self,
            "Table",
            table_name=TENANTS_TABLE_NAME,
            partition_key=dynamodb.Attribute(name=TENANT_KEY, type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            # The catalog is the source of truth for every tenant: `cdk destroy` leaves it.
            removal_policy=RemovalPolicy.RETAIN,
        )

        self.table.add_global_secondary_index(
            index_name=STATUS_INDEX_NAME,
            partition_key=dynamodb.Attribute(name=STATUS_KEY, type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name=TENANT_KEY, type=dynamodb.AttributeType.STRING),
            projection_type=dynamodb.ProjectionType.ALL,
        )

        CfnOutput(self, "TenantsTableName", value=self.table.table_name)
        CfnOutput(self, "TenantsTableArn", value=self.table.table_arn)
