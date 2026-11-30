"""Control-plane DynamoDB table definitions (CP-02 and CP-03).

This module is where the control-plane table constructs are defined. It is intentionally
left as an implementation template until the table tests are authored.

Schemas:

- The placement table is keyed by tenant_id and tracks lease ownership.
- The tenants table is keyed by tenant_id and is the authoritative tenant catalog.
"""

from aws_cdk import RemovalPolicy
from aws_cdk import aws_dynamodb as dynamodb
from constructs import Construct

TENANT_KEY = "tenant_id"
OWNER_TASK_KEY = "owner_task"
EPOCH_KEY = "epoch"
LEASE_UNTIL_KEY = "lease_until"
STATUS_KEY = "status"

STATUS_INDEX_NAME = "ByStatus"

# Fixed names so the worker cluster stack can import the tables by name.
TENANTS_TABLE_NAME = "mtdb-dev-tenants"
PLACEMENT_TABLE_NAME = "mtdb-dev-placement"


class ControlPlaneTables(Construct):
    """DynamoDB tables owned by the control plane."""

    def __init__(self, scope: Construct, construct_id: str) -> None:
        super().__init__(scope, construct_id)

        tenant_key = dynamodb.Attribute(
            name=TENANT_KEY,
            type=dynamodb.AttributeType.STRING,
        )

        self.placement_table = dynamodb.Table(
            self,
            "PlacementTable",
            table_name=PLACEMENT_TABLE_NAME,
            partition_key=tenant_key,
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            removal_policy=RemovalPolicy.RETAIN,
        )

        self.tenants_table = dynamodb.Table(
            self,
            "TenantsTable",
            table_name=TENANTS_TABLE_NAME,
            partition_key=tenant_key,
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            removal_policy=RemovalPolicy.RETAIN,
        )

        self.tenants_table.add_global_secondary_index(
            index_name=STATUS_INDEX_NAME,
            partition_key=dynamodb.Attribute(
                name=STATUS_KEY,
                type=dynamodb.AttributeType.STRING,
            ),
            projection_type=dynamodb.ProjectionType.ALL,
        )
