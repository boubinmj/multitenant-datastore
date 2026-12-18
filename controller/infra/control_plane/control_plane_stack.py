"""Control-plane CDK stack: catalog tables (CP-02, CP-03), the placement controller
(CP-07, CP-08), the tenant API with its workflows (CP-04 to CP-06), the work queues (CP-10), the
canary migration workflow (CP-11) and observability (CP-13)."""

from aws_cdk import Stack
from constructs import Construct

from control_plane.migration_workflow import MigrationWorkflow
from control_plane.observability import Observability
from control_plane.placement_controller import PlacementController
from control_plane.placement_table import PlacementTable
from control_plane.tenant_api import TenantApi
from control_plane.tenants_table import TenantsTable
from control_plane.work_queues import WorkQueues


class ControlPlaneStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.tenants = TenantsTable(self, "Tenants")
        self.placement = PlacementTable(self, "Placement")
        self.placement_controller = PlacementController(
            self,
            "PlacementController",
            tenants_table=self.tenants.table,
            placement_table=self.placement.table,
        )
        self.tenant_api = TenantApi(
            self,
            "TenantApi",
            tenants_table=self.tenants.table,
            placement_table=self.placement.table,
            assign_function=self.placement_controller.assign,
        )
        # CP-10: migrations-q / maintenance-q with DLQs. Producers (CP-11, CP-12) and consumers
        # (CL-11, CL-12) add their own grants.
        self.work_queues = WorkQueues(self, "WorkQueues")
        # CP-11: rolls migrations/v{n}/up.sql out through migrations-q, canary first, then waves.
        self.migrations = MigrationWorkflow(
            self,
            "MigrationWorkflow",
            tenants_table=self.tenants.table,
            migrations_queue=self.work_queues.migrations.queue,
        )
        # CP-13: alarms on every Lambda, workflow and queue above, their SNS topic and the
        # dashboard. Built last: it walks the stack for what to alarm on.
        self.observability = Observability(
            self,
            "Observability",
            tenants_table=self.tenants.table,
            placement_table=self.placement.table,
            work_queues=[self.work_queues.migrations, self.work_queues.maintenance],
        )
