#!/usr/bin/env python3
"""CDK entry point for the control plane (tenant catalog, tenant API, workflows)."""

import os

import aws_cdk as cdk

from control_plane.control_plane_stack import ControlPlaneStack

# Same as worker-cluster and edge: the whole team deploys to Ohio.
REGION = "us-east-2"

app = cdk.App()

ControlPlaneStack(
    app,
    "ControlPlaneStack",
    env=cdk.Environment(
        account=os.getenv("CDK_DEFAULT_ACCOUNT"),
        region=REGION,
    ),
)

app.synth()
