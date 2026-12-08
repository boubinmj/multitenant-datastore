"""Control-plane CDK stack: catalog tables now; the tenant API and workflows later."""

from aws_cdk import Stack
from constructs import Construct

from control_plane.placement_table import PlacementTable
from control_plane.tenants_table import TenantsTable


class ControlPlaneStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.tenants = TenantsTable(self, "Tenants")
        self.placement = PlacementTable(self, "Placement")
