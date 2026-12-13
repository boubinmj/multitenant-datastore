"""CDK synth tests for the CP-03 placement table, and its contract with the worker's client."""

import importlib.util
from pathlib import Path

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.placement_table import (
    EPOCH,
    ITEM_ATTRIBUTES,
    LEASE_SECONDS,
    LEASE_UNTIL,
    OWNER_ADDR,
    OWNER_TASK,
    PLACEMENT_TABLE_NAME,
    RENEW_EVERY_SECONDS,
    TENANT_KEY,
)
from control_plane.tenants_table import TENANTS_TABLE_NAME

# The worker's lease client: worker-cluster/service/app/placement.py.
WORKER_PLACEMENT = (
    Path(__file__).resolve().parents[3] / "worker-cluster" / "service" / "app" / "placement.py"
)


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region="us-east-2"))
    return Template.from_stack(stack)


@pytest.fixture(scope="module")
def worker_placement():
    spec = importlib.util.spec_from_file_location("worker_placement", WORKER_PLACEMENT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _placement_table(template: Template) -> dict:
    tables = template.find_resources(
        "AWS::DynamoDB::Table", {"Properties": {"TableName": PLACEMENT_TABLE_NAME}}
    )
    assert len(tables) == 1
    return next(iter(tables.values()))


def test_stack_has_tenants_and_placement_tables(template: Template) -> None:
    template.resource_count_is("AWS::DynamoDB::Table", 2)
    names = {
        t["Properties"]["TableName"]
        for t in template.find_resources("AWS::DynamoDB::Table").values()
    }
    assert names == {TENANTS_TABLE_NAME, PLACEMENT_TABLE_NAME}


def test_keyed_by_tenant_id_on_demand_with_pitr(template: Template) -> None:
    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {
            "TableName": PLACEMENT_TABLE_NAME,
            "KeySchema": [{"AttributeName": "tenant_id", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True},
        },
    )


def test_no_indexes(template: Template) -> None:
    assert "GlobalSecondaryIndexes" not in _placement_table(template)["Properties"]


def test_retained_on_stack_delete_and_replace(template: Template) -> None:
    table = _placement_table(template)
    assert table["DeletionPolicy"] == "Retain"
    assert table["UpdateReplacePolicy"] == "Retain"


def test_outputs_name_and_arn(template: Template) -> None:
    outputs = template.find_outputs("*")
    assert any(k.startswith("PlacementPlacementTableName") for k in outputs)
    assert any(k.startswith("PlacementPlacementTableArn") for k in outputs)


def test_item_contract_covers_the_issue_fields() -> None:
    assert {TENANT_KEY, OWNER_TASK, EPOCH, LEASE_UNTIL} <= ITEM_ATTRIBUTES.keys()
    assert ITEM_ATTRIBUTES[EPOCH][0] == "N"
    assert ITEM_ATTRIBUTES[LEASE_UNTIL][0] == "N"


def test_renewals_leave_room_for_two_failures() -> None:
    assert LEASE_SECONDS > 2 * RENEW_EVERY_SECONDS


def test_attribute_names_match_the_worker_client(worker_placement) -> None:
    config = worker_placement.PlacementConfig(table_name=PLACEMENT_TABLE_NAME)
    assert (
        config.key_attr,
        config.owner_attr,
        config.epoch_attr,
        config.lease_attr,
        config.addr_attr,
    ) == (TENANT_KEY, OWNER_TASK, EPOCH, LEASE_UNTIL, OWNER_ADDR)


def test_lease_length_matches_the_worker_client(worker_placement) -> None:
    assert worker_placement.DEFAULT_LEASE_SECONDS == LEASE_SECONDS
