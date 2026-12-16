"""Synth-only tests for the worker's use of the control plane's tables.

The tables themselves belong to the control plane stack (controller/infra); this stack only
imports them by name, grants access, and publishes the SSM parameters the control plane reads.
"""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from worker_cluster.worker_cluster_stack import (
    PLACEMENT_TABLE_NAME,
    SSM_PREFIX,
    TENANTS_TABLE_NAME,
    WorkerClusterStack,
)


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = WorkerClusterStack(app, "TestStack")
    return Template.from_stack(stack)


def test_creates_no_tables(template):
    """Imported, not created: `cdk destroy` here must never touch the control plane's data."""
    template.resource_count_is("AWS::DynamoDB::Table", 0)


def _has_statement(template, sid, action):
    template.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": Match.array_with([Match.object_like({"Sid": sid, "Action": action})])
            }
        },
    )


def test_task_role_can_get_and_update_placement(template):
    _has_statement(template, "PlacementLeases", ["dynamodb:GetItem", "dynamodb:UpdateItem"])


def test_task_role_can_only_read_tenants(template):
    # A single action renders as a string, not a list.
    _has_statement(template, "TenantStatus", "dynamodb:GetItem")


def test_container_gets_the_control_plane_table_names(template):
    template.has_resource_properties(
        "AWS::ECS::TaskDefinition",
        {
            "ContainerDefinitions": Match.array_with(
                [
                    Match.object_like(
                        {
                            "Environment": Match.array_with(
                                [
                                    {"Name": "PLACEMENT_TABLE_NAME", "Value": PLACEMENT_TABLE_NAME},
                                    Match.object_like({"Name": "PLACEMENT_TABLE_REGION"}),
                                    {"Name": "TENANTS_TABLE_NAME", "Value": TENANTS_TABLE_NAME},
                                    Match.object_like({"Name": "TENANTS_TABLE_REGION"}),
                                ]
                            )
                        }
                    )
                ]
            )
        },
    )


@pytest.mark.parametrize(
    "name",
    ["vpc-id", "private-subnet-id", "cluster-name", "service-name", "tenant-bucket-name"],
)
def test_publishes_ssm_parameters_for_the_control_plane(template, name):
    # Must match WORKER_*_PARAMETER in controller/infra/control_plane/provision_workflow.py
    # and TENANT_BUCKET_NAME_PARAMETER in delete_workflow.py.
    template.has_resource_properties(
        "AWS::SSM::Parameter", {"Name": f"{SSM_PREFIX}/{name}", "Type": "String"}
    )
