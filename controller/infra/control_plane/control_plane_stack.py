"""Control-plane CDK stack."""

from aws_cdk import Stack
from constructs import Construct

from control_plane.tables import ControlPlaneTables


class ControlPlaneStack(Stack):
    """Compose control-plane infrastructure constructs."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.tables = ControlPlaneTables(self, "Tables")

