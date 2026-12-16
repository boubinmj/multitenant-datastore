"""CL-14: X-Ray daemon sidecar for the worker and router tasks.

The service code (service/app/tracing.py) sends segments over UDP to 127.0.0.1:2000, which
reaches this sidecar because all containers in a Fargate task share one network namespace.
The daemon batches them to X-Ray through the VPC's X-Ray interface endpoint (network.py).
"""

from pathlib import Path

from aws_cdk import Stack
from aws_cdk import aws_ecr_assets as ecr_assets
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs

XRAY_DAEMON_DIR = Path(__file__).resolve().parents[1] / "xray-daemon"
XRAY_DAEMON_PORT = 2000

# Set on the app containers; tracing is off without it (unit tests, local runs).
XRAY_ENV = {"XRAY_ENABLED": "1"}


def add_xray_daemon(
    task_definition: ecs.FargateTaskDefinition,
    *,
    task_role: iam.Role,
    log_group: logs.ILogGroup,
    stream_prefix: str,
) -> ecs.ContainerDefinition:
    """Add the daemon container and let the task role upload traces."""
    # Same Dockerfile for both tasks, so CDK builds and pushes it once (same asset hash).
    image = ecs.ContainerImage.from_asset(
        str(XRAY_DAEMON_DIR), platform=ecr_assets.Platform.LINUX_AMD64
    )
    container = task_definition.add_container(
        "XRayDaemon",
        image=image,
        # Losing traces must never take the app down.
        essential=False,
        cpu=16,
        memory_reservation_mib=32,
        port_mappings=[
            ecs.PortMapping(container_port=XRAY_DAEMON_PORT, protocol=ecs.Protocol.UDP)
        ],
        environment={"AWS_REGION": Stack.of(task_definition).region},
        logging=ecs.LogDrivers.aws_logs(stream_prefix=stream_prefix, log_group=log_group),
    )
    task_role.add_managed_policy(
        iam.ManagedPolicy.from_aws_managed_policy_name("AWSXRayDaemonWriteAccess")
    )
    return container
