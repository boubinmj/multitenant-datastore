"""Control-plane CDK stack: catalog tables (CP-02, CP-03) and the tenant API (CP-04)."""

from aws_cdk import Stack
from constructs import Construct

from control_plane.placement_table import PlacementTable
from control_plane.tenant_api import TenantApi
from control_plane.tenants_table import TenantsTable


class ControlPlaneStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.tenants = TenantsTable(self, "Tenants")
        self.placement = PlacementTable(self, "Placement")
        self.tenant_api = TenantApi(
            self,
            "TenantApi",
            tenants_table=self.tenants.table,
            placement_table=self.placement.table,
        )
