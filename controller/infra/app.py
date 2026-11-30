import os

import aws_cdk as cdk

from control_plane.control_plane_stack import ControlPlaneStack

app = cdk.App()
CONTROL_PLANE_STACK_NAME = "ControlPlaneStack"
ControlPlaneStack(
    app,
    CONTROL_PLANE_STACK_NAME,
    env=cdk.Environment(
        account=os.getenv("CDK_DEFAULT_ACCOUNT"),
        region="us-east-2",
    ),
)

app.synth()