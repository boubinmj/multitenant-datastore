"""CP-07 placement controller: synth assertions, and runs of the rebalance workflow definition
in moto's Step Functions interpreter with the two Lambda steps swapped for Pass states (moto
can't run Lambda code without Docker; the Lambdas have their own tests in
test_placement_lambdas.py)."""

import copy
import json
import time

import aws_cdk as cdk
import boto3
import pytest
from aws_cdk.assertions import Match, Template
from moto import mock_aws

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.placement_controller import (
    ASSIGN_FUNCTION_NAME,
    MOVE_FUNCTION_NAME,
    PLAN_FUNCTION_NAME,
    REBALANCE_ENABLED_CONTEXT,
    REBALANCE_STATE_MACHINE_NAME,
    WORKER_CLUSTER_NAME_PARAMETER,
    WORKER_SERVICE_NAME_PARAMETER,
    WORKER_SUBNET_ID_PARAMETER,
    WORKER_VPC_ID_PARAMETER,
)

REGION = "us-east-2"
ROLE = "arn:aws:iam::123456789012:role/sfn"


def _synth(context=None) -> dict:
    app = cdk.App(context=context or {})
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region=REGION))
    return Template.from_stack(stack).to_json()


@pytest.fixture(scope="module")
def stack_json() -> dict:
    return _synth()


@pytest.fixture(scope="module")
def template(stack_json) -> Template:
    return Template.from_json(stack_json)


def _resources(stack_json, type_):
    return {k: r for k, r in stack_json["Resources"].items() if r["Type"] == type_}


def _function(stack_json, name):
    (fn,) = [
        r["Properties"]
        for r in _resources(stack_json, "AWS::Lambda::Function").values()
        if r["Properties"].get("FunctionName") == name
    ]
    return fn


def _policy_statements(stack_json, role_prefix):
    out = []
    for policy in _resources(stack_json, "AWS::IAM::Policy").values():
        if role_prefix in json.dumps(policy["Properties"]["Roles"]):
            out.extend(policy["Properties"]["PolicyDocument"]["Statement"])
    return out


def _actions(statement):
    actions = statement["Action"]
    return [actions] if isinstance(actions, str) else actions


# ---- synth --------------------------------------------------------------------------------


def test_assign_and_plan_run_outside_the_vpc(stack_json):
    assign = _function(stack_json, ASSIGN_FUNCTION_NAME)
    assert assign["Handler"] == "placement.assign.lambda_handler"
    assert assign["Runtime"] == "python3.13"
    assert "VpcConfig" not in assign  # needs the ECS API, which the worker VPC can't reach
    assert set(assign["Environment"]["Variables"]) == {
        "PLACEMENT_TABLE_NAME", "WORKER_CLUSTER_NAME", "WORKER_SERVICE_NAME", "WORKER_PORT",
    }

    plan = _function(stack_json, PLAN_FUNCTION_NAME)
    assert plan["Handler"] == "placement.plan_rebalance.lambda_handler"
    assert "VpcConfig" not in plan
    assert set(plan["Environment"]["Variables"]) == {
        "PLACEMENT_TABLE_NAME", "TENANTS_TABLE_NAME", "WORKER_CLUSTER_NAME",
        "WORKER_SERVICE_NAME", "WORKER_PORT", "REBALANCE_STATE_MACHINE_ARN",
    }


def test_move_runs_inside_the_worker_vpc(stack_json):
    move = _function(stack_json, MOVE_FUNCTION_NAME)
    assert move["Handler"] == "placement.move_tenant.lambda_handler"
    assert move["VpcConfig"]["SubnetIds"]
    assert len(move["VpcConfig"]["SecurityGroupIds"]) == 1
    # Long enough for drain (60 s) + adopt (120 s) + the rollback window (180 s) + a last
    # adopt on the source (120 s) + one on the target (120 s); the Lambda maximum is 900 s.
    assert 600 <= move["Timeout"] <= 900


def test_move_security_group_only_reaches_worker_port(template):
    template.has_resource_properties(
        "AWS::EC2::SecurityGroup",
        {
            "GroupDescription": Match.string_like_regexp("move_tenant"),
            "SecurityGroupEgress": [
                Match.object_like({"FromPort": 8080, "ToPort": 8080, "IpProtocol": "tcp"})
            ],
        },
    )


def test_worker_cluster_inputs_come_from_ssm(stack_json):
    defaults = {p.get("Default") for p in stack_json.get("Parameters", {}).values()}
    for name in (
        WORKER_VPC_ID_PARAMETER,
        WORKER_SUBNET_ID_PARAMETER,
        WORKER_CLUSTER_NAME_PARAMETER,
        WORKER_SERVICE_NAME_PARAMETER,
    ):
        assert name in defaults


@pytest.mark.parametrize("role", ["PlacementControllerAssign", "PlacementControllerPlanFunction",
                                  "PlacementControllerPlanFailoverFunction"])
def test_ecs_access_is_scoped_to_worker_cluster(stack_json, role):
    statements = _policy_statements(stack_json, role)
    (list_tasks,) = [s for s in statements if "ecs:ListTasks" in _actions(s)]
    assert "ecs:cluster" in json.dumps(list_tasks["Condition"])
    (describe,) = [s for s in statements if "ecs:DescribeTasks" in _actions(s)]
    assert describe["Resource"] != "*"


def test_controller_never_writes_the_placement_table(stack_json):
    # Every lease write stays with the workers (placement-table.md).
    for role in ("PlacementControllerAssign", "PlacementControllerPlan",
                 "PlacementControllerMove", "PlacementControllerFailoverAdopt"):
        actions = {a for s in _policy_statements(stack_json, role) for a in _actions(s)}
        assert not {a for a in actions if a.startswith("dynamodb:")} & {
            "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem",
            "dynamodb:BatchWriteItem", "dynamodb:*",
        }


def test_plan_may_list_only_rebalance_executions(stack_json):
    statements = _policy_statements(stack_json, "PlacementControllerPlanFunction")
    (listing,) = [s for s in statements if "states:ListExecutions" in _actions(s)]
    assert REBALANCE_STATE_MACHINE_NAME in json.dumps(listing["Resource"])


def test_rebalance_state_machine(template):
    template.has_resource_properties(
        "AWS::StepFunctions::StateMachine",
        {"StateMachineName": REBALANCE_STATE_MACHINE_NAME,
         "TracingConfiguration": {"Enabled": True}},
    )


def test_schedule_is_off_until_workers_can_drain(template):
    template.has_resource_properties(
        "AWS::Events::Rule",
        {"ScheduleExpression": "rate(10 minutes)", "State": "DISABLED"},
    )


def test_schedule_can_be_turned_on_with_context():
    rules = _resources(_synth({REBALANCE_ENABLED_CONTEXT: "true"}), "AWS::Events::Rule")
    # The CP-13 owner check has its own (always-on) schedule.
    (rule,) = [
        r for r in rules.values()
        if r["Properties"].get("ScheduleExpression") == "rate(10 minutes)"
    ]
    assert rule["Properties"]["State"] == "ENABLED"
    assert json.loads(rule["Properties"]["Targets"][0]["Input"]) == {"dry_run": False}


# ---- runs in moto's interpreter -----------------------------------------------------------


def _resolve(value):
    """Turn the template's Fn::Join definition into a plain JSON string."""
    if isinstance(value, str):
        return value
    if "Fn::Join" in value:
        sep, parts = value["Fn::Join"]
        return sep.join(_resolve(p) for p in parts)
    if "Ref" in value:
        return {"AWS::Partition": "aws", "AWS::Region": REGION}.get(value["Ref"], value["Ref"])
    if "Fn::GetAtt" in value:
        return f"arn:aws:lambda:{REGION}:123456789012:function:{value['Fn::GetAtt'][0]}"
    raise AssertionError(f"unexpected token {value}")


@pytest.fixture(scope="module")
def definition(stack_json) -> dict:
    machines = _resources(stack_json, "AWS::StepFunctions::StateMachine")
    (props,) = [
        r["Properties"] for r in machines.values()
        if r["Properties"]["StateMachineName"] == REBALANCE_STATE_MACHINE_NAME
    ]
    return json.loads(_resolve(props["DefinitionString"]))


def test_moves_run_one_at_a_time(definition):
    move_each = definition["States"]["MoveEach"]
    assert move_each["Type"] == "Map"
    assert move_each["MaxConcurrency"] == 1
    assert move_each["ItemsPath"] == "$.plan.moves"


def _patched(definition, plan):
    """PlanRebalance returns `plan`; MoveTenant echoes its move with outcome `moved`."""
    d = copy.deepcopy(definition)
    states = d["States"]
    states["PlanRebalance"] = {"Type": "Pass", "Result": plan, "ResultPath": "$.plan",
                               "Next": states["PlanRebalance"]["Next"]}
    processor = states["MoveEach"]["ItemProcessor"]
    processor["States"]["MoveTenant"] = {
        "Type": "Pass",
        "Parameters": {"tenant_id.$": "$.tenant_id", "to_addr.$": "$.to_addr",
                       "outcome": "moved", "reconcile_more": False},
        "Next": processor["States"]["MoveTenant"]["Next"],
    }
    return d


def test_pending_move_is_reconciled_until_it_settles(definition):
    processor = definition["States"]["MoveEach"]["ItemProcessor"]["States"]
    assert processor["MoveTenant"]["Next"] == "MoveSettled"
    (rule,) = processor["MoveSettled"]["Choices"]
    assert rule == {"Variable": "$.reconcile_more", "BooleanEquals": True,
                    "Next": "WaitToReconcile"}
    assert processor["MoveSettled"]["Default"] == "MoveDone"
    assert processor["WaitToReconcile"]["Seconds"] == 30
    assert processor["WaitToReconcile"]["Next"] == "ReconcileMove"
    assert processor["ReconcileMove"]["Next"] == "MoveSettled"
    assert (processor["ReconcileMove"]["Parameters"]["FunctionName"]
            == processor["MoveTenant"]["Parameters"]["FunctionName"])


def test_run_reconciles_a_pending_move(sfn, definition):
    d = _patched(definition, _plan(MOVES[:1]))
    processor = d["States"]["MoveEach"]["ItemProcessor"]["States"]
    processor["MoveTenant"]["Parameters"].update(
        {"outcome": "adopt_pending", "reconcile_more": True}
    )
    processor["WaitToReconcile"]["Seconds"] = 0
    processor["ReconcileMove"] = {
        "Type": "Pass",
        "Parameters": {"tenant_id.$": "$.tenant_id", "to_addr.$": "$.to_addr",
                       "outcome": "moved", "reconcile_more": False},
        "Next": "MoveSettled",
    }
    result = _run(sfn, d)
    assert result["status"] == "SUCCEEDED"
    assert json.loads(result["output"])["results"] == [
        {"tenant_id": "t-1", "to_addr": "10.0.0.2:8080", "outcome": "moved",
         "reconcile_more": False},
    ]


@pytest.fixture
def sfn(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws(config={"stepfunctions": {"execute_state_machine": True}}):
        yield boto3.client("stepfunctions", region_name=REGION)


def _run(sfn, definition, input_=None) -> dict:
    arn = sfn.create_state_machine(
        name="rebalance", definition=json.dumps(definition), roleArn=ROLE
    )["stateMachineArn"]
    execution = sfn.start_execution(stateMachineArn=arn, input=json.dumps(input_ or {}))[
        "executionArn"
    ]
    for _ in range(200):
        result = sfn.describe_execution(executionArn=execution)
        if result["status"] != "RUNNING":
            return result
        time.sleep(0.05)
    raise AssertionError("execution did not finish")


def _plan(moves=(), dry_run=False, skipped=None):
    return {"dry_run": dry_run, "skipped": skipped, "moves": list(moves), "load": {},
            "load_after": {}}


MOVES = [
    {"tenant_id": "t-1", "from_addr": "10.0.0.1:8080", "from_task": "a", "from_epoch": 3,
     "to_addr": "10.0.0.2:8080"},
    {"tenant_id": "t-2", "from_addr": "10.0.0.1:8080", "from_task": "a", "from_epoch": 5,
     "to_addr": "10.0.0.3:8080"},
]


def test_run_moves_each_planned_tenant(sfn, definition):
    result = _run(sfn, _patched(definition, _plan(MOVES)))
    assert result["status"] == "SUCCEEDED"
    out = json.loads(result["output"])
    assert out["results"] == [
        {"tenant_id": "t-1", "to_addr": "10.0.0.2:8080", "outcome": "moved",
         "reconcile_more": False},
        {"tenant_id": "t-2", "to_addr": "10.0.0.3:8080", "outcome": "moved",
         "reconcile_more": False},
    ]


@pytest.mark.parametrize(
    "plan",
    [_plan(MOVES, dry_run=True), _plan(MOVES, skipped="another run"), _plan([])],
    ids=["dry-run", "skipped", "nothing-to-move"],
)
def test_run_moves_nothing(sfn, definition, plan):
    result = _run(sfn, _patched(definition, plan))
    assert result["status"] == "SUCCEEDED"
    assert "results" not in json.loads(result["output"])
