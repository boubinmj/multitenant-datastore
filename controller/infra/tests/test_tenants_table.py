"""CDK synth tests for the CP-02 tenants table."""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.tenants_table import (
    ITEM_ATTRIBUTES,
    STATUS_INDEX_NAME,
    STATUSES,
    TENANTS_TABLE_NAME,
    TRANSITIONS,
    can_transition,
)


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region="us-east-2"))
    return Template.from_stack(stack)


def _tenants_table(template: Template) -> dict:
    tables = template.find_resources(
        "AWS::DynamoDB::Table", {"Properties": {"TableName": TENANTS_TABLE_NAME}}
    )
    assert len(tables) == 1
    return next(iter(tables.values()))


def test_one_table_named_for_the_edge_and_workers(template: Template) -> None:
    # The stack also holds the CP-03 placement table; this checks only the tenants table.
    _tenants_table(template)


def test_keyed_by_tenant_id_on_demand_with_pitr(template: Template) -> None:
    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {
            "TableName": TENANTS_TABLE_NAME,
            "KeySchema": [{"AttributeName": "tenant_id", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True},
        },
    )


def test_retained_on_stack_delete_and_replace(template: Template) -> None:
    table = _tenants_table(template)
    assert table["DeletionPolicy"] == "Retain"
    assert table["UpdateReplacePolicy"] == "Retain"


def test_by_status_index_sorted_by_tenant_id(template: Template) -> None:
    indexes = _tenants_table(template)["Properties"]["GlobalSecondaryIndexes"]
    assert indexes == [
        {
            "IndexName": STATUS_INDEX_NAME,
            "KeySchema": [
                {"AttributeName": "status", "KeyType": "HASH"},
                {"AttributeName": "tenant_id", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }
    ]


def test_outputs_name_and_arn(template: Template) -> None:
    outputs = template.find_outputs("*")
    assert any(k.startswith("TenantsTenantsTableName") for k in outputs)
    assert any(k.startswith("TenantsTenantsTableArn") for k in outputs)


def test_item_contract_covers_the_issue_fields() -> None:
    assert {"tenant_id", "status", "schema_ver", "quota", "kms_key_arn"} <= ITEM_ATTRIBUTES.keys()
    assert STATUSES == ("PROVISIONING", "ACTIVE", "SUSPENDED", "DELETING", "DELETED")
    assert TRANSITIONS.keys() == set(STATUSES)


@pytest.mark.parametrize(
    ("old", "new", "ok"),
    [
        ("PROVISIONING", "ACTIVE", True),
        ("ACTIVE", "SUSPENDED", True),
        ("SUSPENDED", "ACTIVE", True),
        ("SUSPENDED", "DELETING", True),
        ("DELETING", "DELETED", True),
        ("DELETED", "ACTIVE", False),
        ("DELETING", "ACTIVE", False),
        ("PROVISIONING", "SUSPENDED", False),
    ],
)
def test_transitions(old: str, new: str, ok: bool) -> None:
    assert can_transition(old, new) is ok
