"""CDK synth tests for CP-04: the tenant API Lambda, its workflows, grants and SSM parameter."""

import json

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.tenant_api import (
    DELETE_STATE_MACHINE_NAME,
    FUNCTION_NAME,
    PROVISION_STATE_MACHINE_NAME,
    TENANT_API_ARN_PARAMETER,
)


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region="us-east-2"))
    return Template.from_stack(stack)


def _function(template):
    (fn,) = template.find_resources(
        "AWS::Lambda::Function", {"Properties": {"FunctionName": FUNCTION_NAME}}
    ).values()
    return fn["Properties"]


def test_lambda_runtime_and_handler(template):
    props = _function(template)
    assert props["Runtime"] == "python3.13"
    assert props["Handler"] == "handler.lambda_handler"
    assert props["TracingConfig"] == {"Mode": "Active"}


def test_lambda_environment_points_at_tables_and_workflows(template):
    env = _function(template)["Environment"]["Variables"]
    assert "TenantsTable" in json.dumps(env["TENANTS_TABLE_NAME"])
    assert "PlacementTable" in json.dumps(env["PLACEMENT_TABLE_NAME"])
    assert set(env) == {
        "TENANTS_TABLE_NAME",
        "PLACEMENT_TABLE_NAME",
        "PROVISION_STATE_MACHINE_ARN",
        "DELETE_STATE_MACHINE_ARN",
        "EDGE_STACK_NAME",
    }
    assert env["EDGE_STACK_NAME"] == "EdgeStack"
    assert "ProvisionWorkflow" in json.dumps(env["PROVISION_STATE_MACHINE_ARN"])
    assert "DeleteWorkflow" in json.dumps(env["DELETE_STATE_MACHINE_ARN"])


def test_two_named_state_machines(template):
    # Plus the CP-07 rebalance workflow (tests/test_placement_controller.py).
    template.resource_count_is("AWS::StepFunctions::StateMachine", 3)
    for name in (PROVISION_STATE_MACHINE_NAME, DELETE_STATE_MACHINE_NAME):
        template.has_resource_properties(
            "AWS::StepFunctions::StateMachine", {"StateMachineName": name}
        )


def _policy_statements(template):
    statements = []
    for policy in template.find_resources("AWS::IAM::Policy").values():
        roles = json.dumps(policy["Properties"]["Roles"])
        if "TenantApiFunction" in roles:
            statements += policy["Properties"]["PolicyDocument"]["Statement"]
    return statements


def _all_actions(statements):
    return [_actions(s) for s in statements]


def _actions(statement):
    actions = statement["Action"]
    return [actions] if isinstance(actions, str) else actions


def test_lambda_can_write_tenants_read_placement_and_start_workflows(template):
    statements = _policy_statements(template)
    by_resource = [(json.dumps(s["Resource"]), _actions(s)) for s in statements]

    tenants = [a for r, a in by_resource if "TenantsTable" in r]
    placement = [a for r, a in by_resource if "PlacementTable" in r]
    starts = [a for r, a in by_resource if "Workflow" in r]

    assert any("dynamodb:PutItem" in a and "dynamodb:UpdateItem" in a for a in tenants)
    assert placement and all(
        not any(x in a for x in ("dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"))
        for a in placement
    )
    assert sum("states:StartExecution" in a for a in starts) == 2
    # Retries check whether an earlier execution failed.
    assert sum("states:DescribeExecution" in a for a in _all_actions(statements)) >= 1


def test_lambda_can_manage_usage_plans_and_read_edge_stack(template):
    statements = _policy_statements(template)
    apigw = [s for s in statements if any(a.startswith("apigateway:") for a in _actions(s))]
    assert apigw
    resources = json.dumps([s["Resource"] for s in apigw])
    for path in ("/usageplans", "/usageplans/*", "/apikeys", "/apikeys/*"):
        assert f"::{path}" in resources, path
    assert "restapis/*\"" not in resources  # no rights over the API's own routes
    cfn = [s for s in statements if "cloudformation:DescribeStacks" in _actions(s)]
    assert cfn and "stack/EdgeStack/*" in json.dumps(cfn[0]["Resource"])


def test_lambda_arn_published_to_ssm(template):
    template.has_resource_properties(
        "AWS::SSM::Parameter",
        {
            "Name": TENANT_API_ARN_PARAMETER,
            "Type": "String",
            "Value": {"Fn::GetAtt": [Match.string_like_regexp("TenantApiFunction"), "Arn"]},
        },
    )


# The provision workflow is CP-05 now: tests/test_provision_workflow.py.
@pytest.mark.parametrize("workflow, old, new", [("DeleteWorkflow", "DELETING", "DELETED")])
def test_placeholder_workflows_make_conditional_status_change(template, workflow, old, new):
    (sm,) = [
        r
        for logical_id, r in template.find_resources("AWS::StepFunctions::StateMachine").items()
        if workflow in logical_id
    ]
    definition = json.dumps(sm["Properties"]["DefinitionString"])
    assert "updateItem" in definition
    assert "#s = :old" in definition
    assert old in definition and new in definition
    assert "ConditionalCheckFailedException" in definition


def test_outputs(template):
    outputs = template.to_json()["Outputs"]
    for name in ("TenantApiFunctionArn", "ProvisionStateMachineArn", "DeleteStateMachineArn"):
        assert any(name in k for k in outputs), name
