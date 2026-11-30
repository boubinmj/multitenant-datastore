"""CDK synth tests for the control-plane DynamoDB tables."""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from control_plane.tables import (
    STATUS_INDEX_NAME,
    STATUS_KEY,
    TENANT_KEY,
    TENANTS_TABLE_NAME,
    ControlPlaneTables,
)


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = cdk.Stack(app, "TestControlPlaneTables")
    ControlPlaneTables(stack, "Tables")
    return Template.from_stack(stack)


def test_both_tables_are_keyed_by_tenant_id(template: Template) -> None:
    template.all_resources_properties(
        "AWS::DynamoDB::Table",
        {
            "KeySchema": [{"AttributeName": TENANT_KEY, "KeyType": "HASH"}],
        },
    )


def test_both_tables_use_on_demand_billing(template: Template) -> None:
    template.all_resources_properties(
        "AWS::DynamoDB::Table",
        {"BillingMode": "PAY_PER_REQUEST"},
    )


def test_both_tables_enable_point_in_time_recovery(template: Template) -> None:
    template.all_resources_properties(
        "AWS::DynamoDB::Table",
        {
            "PointInTimeRecoverySpecification": {
                "PointInTimeRecoveryEnabled": True,
            },
        },
    )


def test_both_tables_are_retained(template: Template) -> None:
    template_count = template.to_json()
    table_resources = {
        logical_id: resource
        for logical_id, resource in template_count["Resources"].items()
        if resource["Type"] == "AWS::DynamoDB::Table"
    }

    assert len(table_resources) == 2
    for resource in table_resources.values():
        assert resource["DeletionPolicy"] == "Retain"
        assert resource["UpdateReplacePolicy"] == "Retain"


def test_tenants_table_has_by_status_index(template: Template) -> None:
    tenants_tables = [
        resource
        for resource in template.to_json()["Resources"].values()
        if resource["Type"] == "AWS::DynamoDB::Table"
        and resource["Properties"].get("TableName") == TENANTS_TABLE_NAME
    ]
    assert len(tenants_tables) == 1

    # Check the index is on the tenants table itself, not just on any table.
    indexes = tenants_tables[0]["Properties"]["GlobalSecondaryIndexes"]
    assert len(indexes) == 1
    assert indexes[0]["IndexName"] == STATUS_INDEX_NAME
    assert indexes[0]["KeySchema"] == [{"AttributeName": STATUS_KEY, "KeyType": "HASH"}]
    assert indexes[0]["Projection"] == {"ProjectionType": "ALL"}
