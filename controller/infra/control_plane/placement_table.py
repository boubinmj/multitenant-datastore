"""CP-03: the placement table (`mtdb-dev-placement`): which task owns each tenant, under which
epoch, until when.

One item per tenant, keyed by `tenant_id`. DynamoDB only knows about the key; the rest of the
item shape and the lease protocol are an application contract, written down here and in
docs/interfaces/placement-table.md.

The conditional-write helpers (acquire / renew / release / get / holds) are
`PlacementClient` in worker-cluster/service/app/placement.py. The attribute names below must
match its `PlacementConfig` defaults; tests/test_placement_table.py checks that they do.

Who uses it:
- Worker tasks (CL-03/CL-05): acquire, renew and release leases; `holds()` on every request.
- Tenant router (CL-08): reads `owner_addr`, `epoch`, `lease_until` to forward requests.
- CP-04 tenant API: reads `owner_task` for the tenant's placement (`null` if not placed).
"""

from aws_cdk import CfnOutput, RemovalPolicy
from aws_cdk import aws_dynamodb as dynamodb
from constructs import Construct

# Fixed name, so the worker cluster can import it with Table.from_table_name().
PLACEMENT_TABLE_NAME = "mtdb-dev-placement"

TENANT_KEY = "tenant_id"
OWNER_TASK = "owner_task"
EPOCH = "epoch"
LEASE_UNTIL = "lease_until"
OWNER_ADDR = "owner_addr"

# ---- Lease protocol ---------------------------------------------------------------------

# How long one acquire or renew holds the tenant (PlacementClient's DEFAULT_LEASE_SECONDS).
LEASE_SECONDS = 30
# Owners renew this often, so two renewals can fail before the lease runs out.
RENEW_EVERY_SECONDS = 10

# Every attribute of a placement item: name -> (DynamoDB type, present when).
ITEM_ATTRIBUTES: dict[str, tuple[str, str]] = {
    TENANT_KEY: ("S", "always"),
    OWNER_TASK: ("S", "owned"),  # removed on release
    EPOCH: ("N", "always"),  # after the first acquire; +1 on every acquire, never reset
    LEASE_UNTIL: ("N", "owned"),  # Unix time in ms; removed on release
    OWNER_ADDR: ("S", "owned, if the owner gave one"),  # ip:port for the router
}


class PlacementTable(Construct):
    """The placement table and its name/ARN outputs."""

    def __init__(self, scope: Construct, construct_id: str) -> None:
        super().__init__(scope, construct_id)

        self.table = dynamodb.Table(
            self,
            "Table",
            table_name=PLACEMENT_TABLE_NAME,
            partition_key=dynamodb.Attribute(name=TENANT_KEY, type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            # Epochs must never go back (they name the gen-{epoch} prefixes in S3), so the
            # items outlive the stack: `cdk destroy` leaves the table.
            removal_policy=RemovalPolicy.RETAIN,
        )

        CfnOutput(self, "PlacementTableName", value=self.table.table_name)
        CfnOutput(self, "PlacementTableArn", value=self.table.table_arn)
