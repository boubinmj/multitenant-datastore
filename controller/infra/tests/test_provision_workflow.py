"""CP-05 provision workflow.

Two kinds of test:
- synth assertions on the template (names, Lambdas, VPC, IAM, SSM inputs);
- runs of the synthesized state machine definition in moto's Step Functions interpreter, with
  real (moto) DynamoDB and KMS behind it. The two Lambda steps are swapped for Pass states (or a
  failing task), because moto can't run Lambda code without Docker; the Lambdas have their own
  tests in test_provision_lambdas.py.
"""

import copy
import json
import time

import aws_cdk as cdk
import boto3
import pytest
from aws_cdk.assertions import Match, Template
from moto import mock_aws

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.provision_workflow import (
    CREATE_DB_FUNCTION_NAME,
    KMS_TENANT_TAG,
    PICK_OWNER_FUNCTION_NAME,
    WORKER_CLUSTER_NAME_PARAMETER,
    WORKER_SERVICE_NAME_PARAMETER,
    WORKER_SUBNET_ID_PARAMETER,
    WORKER_VPC_ID_PARAMETER,
)
from control_plane.tenant_api import PROVISION_STATE_MACHINE_NAME
from control_plane.tenants_table import TENANTS_TABLE_NAME

REGION = "us-east-2"
ROLE = "arn:aws:iam::123456789012:role/sfn"
TENANT = "acme-corp"
CREATED_AT = "2026-12-08T22:00:00Z"
WORKER = "10.0.1.23:8080"


# ---- synth ------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def stack_json() -> dict:
    app = cdk.App()
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region=REGION))
    return Template.from_stack(stack).to_json()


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


def test_provision_state_machine_keeps_cp04_name_and_logical_id(stack_json):
    machines = _resources(stack_json, "AWS::StepFunctions::StateMachine")
    (logical_id,) = [
        k for k, r in machines.items()
        if r["Properties"]["StateMachineName"] == PROVISION_STATE_MACHINE_NAME
    ]
    # Same id as the CP-04 placeholder: CloudFormation updates it in place. A new logical id
    # would try to create a second machine with the same fixed name and fail.
    assert logical_id.startswith("TenantApiProvisionWorkflow")
    assert not logical_id.startswith("TenantApiProvisionWorkflowProvision")


def test_step_lambdas(stack_json):
    pick = _function(stack_json, PICK_OWNER_FUNCTION_NAME)
    assert pick["Handler"] == "pick_owner.lambda_handler"
    assert pick["Runtime"] == "python3.13"
    assert "VpcConfig" not in pick  # needs the ECS API, which the worker VPC can't reach
    assert set(pick["Environment"]["Variables"]) == {
        "PLACEMENT_TABLE_NAME", "WORKER_CLUSTER_NAME", "WORKER_SERVICE_NAME", "WORKER_PORT",
    }

    create = _function(stack_json, CREATE_DB_FUNCTION_NAME)
    assert create["Handler"] == "create_db.lambda_handler"
    assert create["VpcConfig"]["SubnetIds"]  # runs inside the worker VPC
    assert len(create["VpcConfig"]["SecurityGroupIds"]) == 1
    # Reads the placement table to confirm a live lease behind 409 TENANT_EXISTS.
    assert "PlacementTable" in json.dumps(create["Environment"]["Variables"]["PLACEMENT_TABLE_NAME"])


def test_create_db_can_read_placement_table(stack_json):
    (fn_logical_id,) = [
        k for k, r in _resources(stack_json, "AWS::Lambda::Function").items()
        if r["Properties"].get("FunctionName") == CREATE_DB_FUNCTION_NAME
    ]
    role = stack_json["Resources"][fn_logical_id]["Properties"]["Role"]["Fn::GetAtt"][0]
    statements = [
        s
        for p in _resources(stack_json, "AWS::IAM::Policy").values()
        if {"Ref": role} in p["Properties"]["Roles"]
        for s in p["Properties"]["PolicyDocument"]["Statement"]
    ]
    reads = [s for s in statements if "dynamodb:GetItem" in _actions(s)]
    assert reads and "PlacementTable" in json.dumps(reads)


def test_create_db_security_group_only_reaches_worker_port_and_dynamodb(template):
    (sg,) = template.find_resources(
        "AWS::EC2::SecurityGroup",
        {"Properties": {"GroupDescription": Match.string_like_regexp("create_db")}},
    ).values()
    ports = sorted(
        (rule["IpProtocol"], rule["FromPort"], rule["ToPort"])
        for rule in sg["Properties"]["SecurityGroupEgress"]
    )
    assert ports == [("tcp", 443, 443), ("tcp", 8080, 8080)]


def test_worker_cluster_inputs_come_from_ssm(stack_json):
    defaults = {p.get("Default") for p in stack_json.get("Parameters", {}).values()}
    for name in (
        WORKER_VPC_ID_PARAMETER,
        WORKER_SUBNET_ID_PARAMETER,
        WORKER_CLUSTER_NAME_PARAMETER,
        WORKER_SERVICE_NAME_PARAMETER,
    ):
        assert name in defaults


def _statements(stack_json):
    out = []
    for policy in _resources(stack_json, "AWS::IAM::Policy").values():
        out.extend(policy["Properties"]["PolicyDocument"]["Statement"])
    return out


def _actions(statement):
    actions = statement["Action"]
    return [actions] if isinstance(actions, str) else actions


def test_state_machine_can_create_tag_and_delete_keys(stack_json):
    actions = {a for s in _statements(stack_json) for a in _actions(s)}
    assert {"kms:CreateKey", "kms:TagResource", "kms:ScheduleKeyDeletion"} <= actions
    # Never key administration beyond that.
    assert not any(a in actions for a in ("kms:*", "kms:PutKeyPolicy", "kms:DisableKey"))


def test_pick_owner_ecs_access_is_scoped_to_worker_cluster(stack_json):
    (list_tasks,) = [s for s in _statements(stack_json) if "ecs:ListTasks" in _actions(s)]
    assert "ecs:cluster" in json.dumps(list_tasks["Condition"])


# ---- runs in moto's interpreter -----------------------------------------------------------


def _resolve(value, refs):
    """Turn the template's Fn::Join definition into a plain JSON string."""
    if isinstance(value, str):
        return value
    if "Fn::Join" in value:
        sep, parts = value["Fn::Join"]
        return sep.join(_resolve(p, refs) for p in parts)
    if "Ref" in value:
        return refs.get(value["Ref"], value["Ref"])
    if "Fn::GetAtt" in value:
        return f"arn:aws:lambda:{REGION}:123456789012:function:{value['Fn::GetAtt'][0]}"
    raise AssertionError(f"unexpected token {value}")


@pytest.fixture(scope="module")
def definition(stack_json) -> dict:
    machines = _resources(stack_json, "AWS::StepFunctions::StateMachine")
    (props,) = [
        r["Properties"] for r in machines.values()
        if r["Properties"]["StateMachineName"] == PROVISION_STATE_MACHINE_NAME
    ]
    tables = {
        k: r["Properties"]["TableName"]
        for k, r in _resources(stack_json, "AWS::DynamoDB::Table").items()
    }
    refs = {"AWS::Partition": "aws", "AWS::Region": REGION, **tables}
    return json.loads(_resolve(props["DefinitionString"], refs))


def _pass(state, result):
    """A Lambda Task state replaced by a Pass with the same ResultPath and Next."""
    return {"Type": "Pass", "Result": result, "ResultPath": state["ResultPath"],
            "Next": state["Next"]}


def _failing(state):
    """A Task that always fails (GetItem on a missing table), keeping the state's Catch."""
    return {
        "Type": "Task",
        "Resource": "arn:aws:states:::dynamodb:getItem",
        "Parameters": {"TableName": "no-such-table", "Key": {"tenant_id": {"S": "x"}}},
        "ResultPath": state["ResultPath"],
        "Catch": state["Catch"],
        "Next": state["Next"],
    }


def _set_status(state, status):
    """Stand-in for CreateDb that also moves the tenant to `status` (a concurrent DELETE)."""
    return {
        "Type": "Task",
        "Resource": "arn:aws:states:::dynamodb:updateItem",
        "Parameters": {
            "TableName": TENANTS_TABLE_NAME,
            "Key": {"tenant_id": {"S.$": "$.tenant_id"}},
            "UpdateExpression": "SET #s = :s",
            "ExpressionAttributeNames": {"#s": "status"},
            "ExpressionAttributeValues": {":s": {"S": status}},
        },
        "ResultPath": None,
        "Next": state["Next"],
    }


def _patched(definition, create_db="ok"):
    d = copy.deepcopy(definition)
    states = d["States"]
    states["PickOwner"] = _pass(states["PickOwner"], {"candidates": [WORKER]})
    if create_db == "ok":
        states["CreateDb"] = _pass(states["CreateDb"], {"owner_addr": WORKER, "created": True})
    elif create_db == "fail":
        states["CreateDb"] = _failing(states["CreateDb"])
    else:
        states["CreateDb"] = _set_status(states["CreateDb"], create_db)
    return d


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws(config={"stepfunctions": {"execute_state_machine": True}}):
        ddb = boto3.resource("dynamodb", region_name=REGION)
        table = ddb.create_table(
            TableName=TENANTS_TABLE_NAME,
            KeySchema=[{"AttributeName": "tenant_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        yield {
            "table": table,
            "kms": boto3.client("kms", region_name=REGION),
            "sfn": boto3.client("stepfunctions", region_name=REGION),
        }


def _put_tenant(aws, status="PROVISIONING", **extra):
    aws["table"].put_item(
        Item={"tenant_id": TENANT, "status": status, "schema_ver": 0, "created_at": CREATED_AT,
              "updated_at": CREATED_AT, **extra}
    )


def _run(aws, definition) -> dict:
    arn = aws["sfn"].create_state_machine(
        name="provision", definition=json.dumps(definition), roleArn=ROLE
    )["stateMachineArn"]
    execution = aws["sfn"].start_execution(
        stateMachineArn=arn,
        name="provision-acme-corp-20261208T220000Z",
        input=json.dumps({"tenant_id": TENANT, "quota": {}, "created_at": CREATED_AT}),
    )["executionArn"]
    for _ in range(200):
        result = aws["sfn"].describe_execution(executionArn=execution)
        if result["status"] != "RUNNING":
            return result
        time.sleep(0.05)
    raise AssertionError("execution did not finish")


def _tenant(aws):
    return aws["table"].get_item(Key={"tenant_id": TENANT}, ConsistentRead=True).get("Item")


def _keys(aws):
    out = {}
    for k in aws["kms"].list_keys()["Keys"]:
        meta = aws["kms"].describe_key(KeyId=k["KeyId"])["KeyMetadata"]
        out[meta["Arn"]] = meta["KeyState"]
    return out


def test_provisions_key_and_marks_active(aws, definition):
    _put_tenant(aws)
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED", result

    item = _tenant(aws)
    assert item["status"] == "ACTIVE"
    assert _keys(aws) == {item["kms_key_arn"]: "Enabled"}
    tags = aws["kms"].list_resource_tags(KeyId=item["kms_key_arn"])["Tags"]
    assert {"TagKey": KMS_TENANT_TAG, "TagValue": TENANT} in tags
    assert item["updated_at"] != CREATED_AT


def test_retry_reuses_saved_key(aws, definition):
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    _put_tenant(aws, kms_key_arn=key_arn)
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED", result

    item = _tenant(aws)
    assert item["status"] == "ACTIVE"
    assert item["kms_key_arn"] == key_arn
    assert list(_keys(aws)) == [key_arn]  # no second key


def test_already_active_is_a_no_op(aws, definition):
    _put_tenant(aws, status="ACTIVE", kms_key_arn="arn:aws:kms:us-east-2:1:key/x")
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED"
    assert _keys(aws) == {}
    assert _tenant(aws)["updated_at"] == CREATED_AT


def test_deleting_tenant_is_left_to_delete_workflow(aws, definition):
    _put_tenant(aws, status="DELETING")
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED"
    assert _keys(aws) == {}
    assert _tenant(aws)["status"] == "DELETING"


def test_missing_tenant_fails(aws, definition):
    result = _run(aws, _patched(definition))
    assert result["status"] == "FAILED"
    assert result.get("error") == "TenantNotFound"


def test_failure_rolls_back_to_clean_row(aws, definition):
    _put_tenant(aws)
    result = _run(aws, _patched(definition, create_db="fail"))
    assert result["status"] == "FAILED", result
    assert result.get("error")  # the step's error is passed through

    item = _tenant(aws)
    # Clean: still PROVISIONING with no key, so the next create (`-r1`) starts over.
    assert item["status"] == "PROVISIONING"
    assert "kms_key_arn" not in item
    assert list(_keys(aws).values()) == ["PendingDeletion"]


def test_delete_during_provisioning_wins(aws, definition):
    _put_tenant(aws)
    # The tenant moves to DELETING while the worker is creating the .db.
    result = _run(aws, _patched(definition, create_db="DELETING"))
    assert result["status"] == "SUCCEEDED", result

    item = _tenant(aws)
    assert item["status"] == "DELETING"  # MarkActive's condition failed; not flipped back
    # The key stays on the row, for the delete workflow (CP-06) to schedule for deletion.
    assert _keys(aws) == {item["kms_key_arn"]: "Enabled"}
