"""CP-06 delete workflow.

Two kinds of test, as for the provision workflow (test_provision_workflow.py):
- synth assertions on the template (names, Lambdas, VPC, IAM, SSM inputs);
- runs of the synthesized state machine definition in moto's Step Functions interpreter, with
  real (moto) DynamoDB and KMS behind it. The three Lambda steps are swapped for Pass states (or
  a failing task), because moto can't run Lambda code without Docker; the Lambdas have their own
  tests in test_delete_lambdas.py.
"""

import copy
import json
import time

import aws_cdk as cdk
import boto3
import pytest
from aws_cdk.assertions import Template
from moto import mock_aws

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.delete_workflow import (
    DELETE_BACKUPS_FUNCTION_NAME,
    RELEASE_FUNCTION_NAME,
    TENANT_BUCKET_NAME_PARAMETER,
)
from control_plane.provision_workflow import WORKER_SUBNET_ID_PARAMETER, WORKER_VPC_ID_PARAMETER
from control_plane.tenant_api import DELETE_STATE_MACHINE_NAME
from control_plane.tenants_table import TENANTS_TABLE_NAME

REGION = "us-east-2"
ROLE = "arn:aws:iam::123456789012:role/sfn"
TENANT = "acme-corp"
CREATED_AT = "2026-12-08T22:00:00Z"
REQUESTED_AT = "2026-12-15T10:00:00Z"
WORKER = "10.0.1.23:8080"


# ---- synth ------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def stack_json() -> dict:
    app = cdk.App()
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region=REGION))
    return Template.from_stack(stack).to_json()


def _resources(stack_json, type_):
    return {k: r for k, r in stack_json["Resources"].items() if r["Type"] == type_}


def _function(stack_json, name):
    (item,) = [
        (k, r["Properties"])
        for k, r in _resources(stack_json, "AWS::Lambda::Function").items()
        if r["Properties"].get("FunctionName") == name
    ]
    return item


def _role_statements(stack_json, function_name):
    logical_id, _ = _function(stack_json, function_name)
    role = stack_json["Resources"][logical_id]["Properties"]["Role"]["Fn::GetAtt"][0]
    return [
        s
        for p in _resources(stack_json, "AWS::IAM::Policy").values()
        if {"Ref": role} in p["Properties"]["Roles"]
        for s in p["Properties"]["PolicyDocument"]["Statement"]
    ]


def _actions(statement):
    actions = statement["Action"]
    return [actions] if isinstance(actions, str) else actions


def test_delete_state_machine_keeps_cp04_name_and_logical_id(stack_json):
    machines = _resources(stack_json, "AWS::StepFunctions::StateMachine")
    (logical_id,) = [
        k for k, r in machines.items()
        if r["Properties"]["StateMachineName"] == DELETE_STATE_MACHINE_NAME
    ]
    # Same id as the CP-04 placeholder: CloudFormation updates it in place.
    assert logical_id.startswith("TenantApiDeleteWorkflow")
    assert not logical_id.startswith("TenantApiDeleteWorkflowDelete")


def test_release_lambda_runs_in_worker_vpc_and_only_reaches_worker_port(stack_json):
    _, props = _function(stack_json, RELEASE_FUNCTION_NAME)
    assert props["Handler"] == "release_tenant.lambda_handler"
    assert props["VpcConfig"]["SubnetIds"]
    (sg_ref,) = props["VpcConfig"]["SecurityGroupIds"]
    sg = stack_json["Resources"][sg_ref["Fn::GetAtt"][0]]["Properties"]
    ports = [(r["IpProtocol"], r["FromPort"], r["ToPort"]) for r in sg["SecurityGroupEgress"]]
    assert ports == [("tcp", 8080, 8080)]
    # No AWS calls from inside the VPC.
    assert not [s for s in _role_statements(stack_json, RELEASE_FUNCTION_NAME)
                if any(a.startswith(("dynamodb:", "s3:", "kms:")) for a in _actions(s))]


def test_release_tolerates_workers_without_delete_by_default(stack_json):
    _, props = _function(stack_json, RELEASE_FUNCTION_NAME)
    assert props["Environment"]["Variables"]["REQUIRE_WORKER_DELETE"] == "false"


def test_require_worker_delete_can_be_turned_on_with_context():
    app = cdk.App(context={"requireWorkerDelete": "true"})
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region=REGION))
    _, props = _function(Template.from_stack(stack).to_json(), RELEASE_FUNCTION_NAME)
    assert props["Environment"]["Variables"]["REQUIRE_WORKER_DELETE"] == "true"


def test_backups_lambda_is_scoped_to_the_tenants_prefix(stack_json):
    _, props = _function(stack_json, DELETE_BACKUPS_FUNCTION_NAME)
    assert props["Handler"] == "delete_backups.lambda_handler"
    assert "VpcConfig" not in props  # S3 API only
    assert "TENANT_BUCKET_NAME" in props["Environment"]["Variables"]

    statements = _role_statements(stack_json, DELETE_BACKUPS_FUNCTION_NAME)
    s3 = [s for s in statements if any(a.startswith("s3:") for a in _actions(s))]
    actions = sorted(a for s in s3 for a in _actions(s))
    assert actions == ["s3:DeleteObject", "s3:ListBucket"]
    text = json.dumps(s3)
    assert "/tenants/*" in text and '"tenants/*"' in text  # objects and list prefix
    assert "migrations" not in text


def test_inputs_come_from_ssm(stack_json):
    defaults = {p.get("Default") for p in stack_json.get("Parameters", {}).values()}
    for name in (TENANT_BUCKET_NAME_PARAMETER, WORKER_VPC_ID_PARAMETER,
                 WORKER_SUBNET_ID_PARAMETER):
        assert name in defaults


def test_state_machine_can_schedule_and_describe_keys_only(stack_json):
    machines = _resources(stack_json, "AWS::StepFunctions::StateMachine")
    (props,) = [r["Properties"] for r in machines.values()
                if r["Properties"]["StateMachineName"] == DELETE_STATE_MACHINE_NAME]
    role = props["RoleArn"]["Fn::GetAtt"][0]
    actions = {
        a
        for p in _resources(stack_json, "AWS::IAM::Policy").values()
        if {"Ref": role} in p["Properties"]["Roles"]
        for s in p["Properties"]["PolicyDocument"]["Statement"]
        for a in _actions(s)
    }
    kms = {a for a in actions if a.startswith("kms:")}
    assert kms == {"kms:ScheduleKeyDeletion", "kms:DescribeKey"}
    assert "dynamodb:DeleteItem" not in actions  # rows are kept: DELETED, not removed


# ---- definition ---------------------------------------------------------------------------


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
        if r["Properties"]["StateMachineName"] == DELETE_STATE_MACHINE_NAME
    ]
    tables = {
        k: r["Properties"]["TableName"]
        for k, r in _resources(stack_json, "AWS::DynamoDB::Table").items()
    }
    refs = {"AWS::Partition": "aws", "AWS::Region": REGION, **tables}
    return json.loads(_resolve(props["DefinitionString"], refs))


def test_list_workers_invokes_placement_assign_and_tolerates_no_workers(definition):
    state = definition["States"]["ListWorkers"]
    assert ":function:PlacementControllerAssignFunction" in state["Parameters"]["FunctionName"]
    catches = [(c["ErrorEquals"], c["Next"]) for c in state["Catch"]]
    # NoWorkerAvailable must be caught before the catch-all.
    assert catches[0] == (["NoWorkerAvailable"], "NoWorkers")
    assert definition["States"]["NoWorkers"]["Next"] == "ReleaseOnWorkers"


def test_release_retries_unreachable_owner(definition):
    retried = [r["ErrorEquals"] for r in definition["States"]["ReleaseOnWorkers"]["Retry"]]
    assert ["WorkerUnavailable"] in retried


def test_delete_backups_loops_until_done(definition):
    choice = definition["States"]["BackupsGone?"]
    assert choice["Default"] == "DeleteBackups"
    assert choice["Choices"][0]["Next"] == "HasKey?"


# ---- runs in moto's interpreter -----------------------------------------------------------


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
    """Stand-in for DeleteBackups that also moves the tenant to `status` (another run won)."""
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
        "ResultSelector": {"deleted": 0, "done": True},
        "ResultPath": state["ResultPath"],
        "Next": state["Next"],
    }


def _patched(definition, release="ok", backups="ok"):
    d = copy.deepcopy(definition)
    states = d["States"]
    states["ListWorkers"] = _pass(
        states["ListWorkers"], {"candidates": [WORKER], "current_owner": WORKER}
    )
    if release == "ok":
        states["ReleaseOnWorkers"] = _pass(
            states["ReleaseOnWorkers"], {"released": [WORKER], "unsupported": [], "skipped": []}
        )
    else:
        states["ReleaseOnWorkers"] = _failing(states["ReleaseOnWorkers"])
    if backups == "ok":
        states["DeleteBackups"] = _pass(states["DeleteBackups"], {"deleted": 3, "done": True})
    else:
        states["DeleteBackups"] = _set_status(states["DeleteBackups"], backups)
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


def _put_tenant(aws, status="DELETING", **extra):
    aws["table"].put_item(
        Item={"tenant_id": TENANT, "status": status, "schema_ver": 0, "created_at": CREATED_AT,
              "updated_at": REQUESTED_AT, **extra}
    )


def _run(aws, definition) -> dict:
    arn = aws["sfn"].create_state_machine(
        name="delete", definition=json.dumps(definition), roleArn=ROLE
    )["stateMachineArn"]
    execution = aws["sfn"].start_execution(
        stateMachineArn=arn,
        name="delete-acme-corp-20261215T100000Z",
        input=json.dumps({"tenant_id": TENANT, "requested_at": REQUESTED_AT}),
    )["executionArn"]
    for _ in range(200):
        result = aws["sfn"].describe_execution(executionArn=execution)
        if result["status"] != "RUNNING":
            return result
        time.sleep(0.05)
    raise AssertionError("execution did not finish")


def _tenant(aws):
    return aws["table"].get_item(Key={"tenant_id": TENANT}, ConsistentRead=True).get("Item")


def _key_state(aws, arn):
    return aws["kms"].describe_key(KeyId=arn)["KeyMetadata"]["KeyState"]


def test_deletes_key_and_marks_deleted(aws, definition):
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    _put_tenant(aws, kms_key_arn=key_arn)
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED", result

    item = _tenant(aws)
    assert item["status"] == "DELETED"
    assert item["updated_at"] != REQUESTED_AT
    # Kept on the row, so an operator can still CancelKeyDeletion within the 7 days.
    assert item["kms_key_arn"] == key_arn
    assert _key_state(aws, key_arn) == "PendingDeletion"


def test_tenant_without_key_is_marked_deleted(aws, definition):
    # Deleted while PROVISIONING, before CP-05 saved a key.
    _put_tenant(aws)
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED", result
    assert _tenant(aws)["status"] == "DELETED"


def test_retry_with_key_already_pending_deletion(aws, definition):
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    aws["kms"].schedule_key_deletion(KeyId=key_arn, PendingWindowInDays=7)
    _put_tenant(aws, kms_key_arn=key_arn)
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED", result
    assert _tenant(aws)["status"] == "DELETED"
    assert _key_state(aws, key_arn) == "PendingDeletion"


def test_already_deleted_is_a_no_op(aws, definition):
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    _put_tenant(aws, status="DELETED", kms_key_arn=key_arn)
    result = _run(aws, _patched(definition))
    assert result["status"] == "SUCCEEDED"
    assert _tenant(aws)["updated_at"] == REQUESTED_AT
    assert _key_state(aws, key_arn) == "Enabled"


@pytest.mark.parametrize("status", ["ACTIVE", "SUSPENDED", "PROVISIONING"])
def test_tenant_not_deleting_fails_without_touching_anything(aws, definition, status):
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    _put_tenant(aws, status=status, kms_key_arn=key_arn)
    result = _run(aws, _patched(definition))
    assert result["status"] == "FAILED"
    assert result.get("error") == "TenantNotDeleting"
    assert _tenant(aws)["status"] == status
    assert _key_state(aws, key_arn) == "Enabled"


def test_missing_tenant_fails(aws, definition):
    result = _run(aws, _patched(definition))
    assert result["status"] == "FAILED"
    assert result.get("error") == "TenantNotFound"


def test_failed_release_leaves_tenant_deleting_for_a_retry(aws, definition):
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    _put_tenant(aws, kms_key_arn=key_arn)
    result = _run(aws, _patched(definition, release="fail"))
    assert result["status"] == "FAILED", result
    assert result.get("error")  # the step's error is passed through

    assert _tenant(aws)["status"] == "DELETING"  # the API's next DELETE starts `-r1`
    assert _key_state(aws, key_arn) == "Enabled"  # nothing after the failed step ran


def test_lost_race_on_mark_deleted_ends_as_already_deleted(aws, definition):
    _put_tenant(aws)
    # Another run marks the tenant DELETED while this one is deleting backups.
    result = _run(aws, _patched(definition, backups="DELETED"))
    assert result["status"] == "SUCCEEDED", result
    assert _tenant(aws)["status"] == "DELETED"


def _s3_delete_backups(state, bucket, key):
    """Stand-in for DeleteBackups that really deletes a backup object (moto S3)."""
    return {
        "Type": "Task",
        "Resource": "arn:aws:states:::aws-sdk:s3:deleteObject",
        "Parameters": {"Bucket": bucket, "Key": key},
        "ResultSelector": {"deleted": 1, "done": True},
        "ResultPath": state["ResultPath"],
        "Next": state["Next"],
    }


def test_owner_that_cannot_confirm_cleanup_keeps_backups_and_key(aws, definition):
    # The live owner has no DELETE endpoint (405), so release_tenant raises
    # WorkerDeleteUnsupported (test_delete_lambdas.py). Here: the release step fails, and
    # nothing after it may run.
    bucket, key = "tenant-data", f"tenants/{TENANT}/gen-1/ltx/0000.ltx"
    s3 = boto3.client("s3", region_name=REGION)
    s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": REGION})
    s3.put_object(Bucket=bucket, Key=key, Body=b"x")
    key_arn = aws["kms"].create_key()["KeyMetadata"]["Arn"]
    _put_tenant(aws, kms_key_arn=key_arn)

    d = _patched(definition, release="fail")
    d["States"]["DeleteBackups"] = _s3_delete_backups(d["States"]["DeleteBackups"], bucket, key)
    result = _run(aws, d)
    assert result["status"] == "FAILED", result

    assert _tenant(aws)["status"] == "DELETING"
    assert s3.get_object(Bucket=bucket, Key=key)["Body"].read() == b"x"  # backups intact
    assert _key_state(aws, key_arn) == "Enabled"


def test_stand_in_really_deletes_backups_when_release_succeeds(aws, definition):
    # Guards the test above: the same stand-in does delete when the run gets that far.
    bucket, key = "tenant-data", f"tenants/{TENANT}/gen-1/ltx/0000.ltx"
    s3 = boto3.client("s3", region_name=REGION)
    s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": REGION})
    s3.put_object(Bucket=bucket, Key=key, Body=b"x")
    _put_tenant(aws)

    d = _patched(definition)
    d["States"]["DeleteBackups"] = _s3_delete_backups(d["States"]["DeleteBackups"], bucket, key)
    result = _run(aws, d)
    assert result["status"] == "SUCCEEDED", result
    assert s3.list_objects_v2(Bucket=bucket).get("KeyCount", 0) == 0
    assert _tenant(aws)["status"] == "DELETED"
