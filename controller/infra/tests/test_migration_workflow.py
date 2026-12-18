"""CP-11 canary migration workflow.

Two kinds of test, as for the provision and delete workflows:
- synth assertions on the template (names, Lambdas, IAM, the queue, timeouts, alarms);
- runs of the synthesized definition in moto's Step Functions interpreter. moto can't run
  Lambda code without Docker, so each Lambda Task is swapped for an SQS waitForTaskToken Task
  to a "lambda" queue; a thread in the test calls the real handler (lambdas/migrate/*.py,
  against moto S3 and DynamoDB) and answers the token with {"Payload": <result>}, exactly what
  the Lambda integration returns. SendMigration is left as it is: another thread plays the
  CL-11 worker on migrations-q, bumps schema_ver and answers the token.
"""

import copy
import json
import threading
import time

import aws_cdk as cdk
import boto3
import pytest
from aws_cdk.assertions import Template
from lambdas.migrate import evaluate as evaluate_lambda
from lambdas.migrate import plan as plan_lambda
from moto import mock_aws

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.delete_workflow import TENANT_BUCKET_NAME_PARAMETER
from control_plane.migration_workflow import (
    EVALUATE_FUNCTION_NAME,
    FAILURE_THRESHOLD_ERROR,
    MIGRATION_TIMEOUT,
    PLAN_FUNCTION_NAME,
    STATE_MACHINE_NAME,
    WAVE_CONCURRENCY,
)
from control_plane.observability import function_alarm_name, state_machine_alarm_name
from control_plane.tenants_table import TENANTS_TABLE_NAME
from control_plane.work_queues import MIGRATIONS

REGION = "us-east-2"
ROLE = "arn:aws:iam::123456789012:role/sfn"
BUCKET = "mtdb-tenant-data-test"
SQL = "alter table notes add column tag text"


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
    _, props = _function(stack_json, function_name)
    role = props["Role"]["Fn::GetAtt"][0]
    return [
        s
        for policy in _resources(stack_json, "AWS::IAM::Policy").values()
        if {"Ref": role} in policy["Properties"]["Roles"]
        for s in policy["Properties"]["PolicyDocument"]["Statement"]
    ]


def _actions(statement):
    actions = statement["Action"]
    return [actions] if isinstance(actions, str) else actions


def _logical_id(stack_json, type_, name_key, name):
    (key,) = [k for k, r in _resources(stack_json, type_).items()
              if r["Properties"].get(name_key) == name]
    return key


def test_lambdas_run_outside_the_vpc(stack_json):
    for name, handler in ((PLAN_FUNCTION_NAME, "plan.lambda_handler"),
                          (EVALUATE_FUNCTION_NAME, "evaluate.lambda_handler")):
        _, props = _function(stack_json, name)
        assert props["Handler"] == handler
        assert "VpcConfig" not in props
        assert props["Environment"]["Variables"]["TENANTS_TABLE_NAME"]


def test_plan_reads_tenants_and_writes_only_migrations_prefix(stack_json):
    statements = _role_statements(stack_json, PLAN_FUNCTION_NAME)
    s3 = [s for s in statements if any(a.startswith("s3:") for a in _actions(s))]
    assert sorted(a for s in s3 for a in _actions(s)) == [
        "s3:GetObject", "s3:ListBucket", "s3:PutObject"
    ]
    text = json.dumps(s3)
    assert "/migrations/*" in text and '"migrations/*"' in text
    assert "tenants/" not in text
    ddb = sorted(a for s in statements for a in _actions(s) if a.startswith("dynamodb:"))
    assert "dynamodb:Query" in ddb
    assert not [a for a in ddb if a in ("dynamodb:PutItem", "dynamodb:UpdateItem",
                                        "dynamodb:DeleteItem")]
    _, props = _function(stack_json, PLAN_FUNCTION_NAME)
    assert "TENANT_BUCKET_NAME" in props["Environment"]["Variables"]


def test_evaluate_can_only_get_and_update_tenant_rows(stack_json):
    statements = _role_statements(stack_json, EVALUATE_FUNCTION_NAME)
    actions = sorted(a for s in statements for a in _actions(s) if a.startswith("dynamodb:"))
    assert actions == ["dynamodb:GetItem", "dynamodb:UpdateItem"]
    assert not [a for s in statements for a in _actions(s) if a.startswith("s3:")]


def test_bucket_comes_from_ssm(stack_json):
    params = stack_json["Parameters"]
    assert any(p.get("Default") == TENANT_BUCKET_NAME_PARAMETER for p in params.values())


def test_state_machine_can_send_to_migrations_queue(stack_json):
    machine = _logical_id(stack_json, "AWS::StepFunctions::StateMachine",
                          "StateMachineName", STATE_MACHINE_NAME)
    role = _resources(stack_json, "AWS::StepFunctions::StateMachine")[machine][
        "Properties"]["RoleArn"]["Fn::GetAtt"][0]
    queue = _logical_id(stack_json, "AWS::SQS::Queue", "QueueName", MIGRATIONS.queue_name)
    statements = [
        s
        for policy in _resources(stack_json, "AWS::IAM::Policy").values()
        if {"Ref": role} in policy["Properties"]["Roles"]
        for s in policy["Properties"]["PolicyDocument"]["Statement"]
    ]
    sends = [s for s in statements if "sqs:SendMessage" in _actions(s)]
    assert sends and all(s["Resource"] == {"Fn::GetAtt": [queue, "Arn"]} for s in sends)


def test_alarms_cover_the_workflow_and_its_lambdas(stack_json):
    names = {r["Properties"].get("AlarmName")
             for r in _resources(stack_json, "AWS::CloudWatch::Alarm").values()}
    assert state_machine_alarm_name(STATE_MACHINE_NAME) in names
    assert function_alarm_name(PLAN_FUNCTION_NAME) in names
    assert function_alarm_name(EVALUATE_FUNCTION_NAME) in names


# ---- definition ---------------------------------------------------------------------------


def _resolve(value, refs):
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
    (props,) = [r["Properties"] for r in machines.values()
                if r["Properties"]["StateMachineName"] == STATE_MACHINE_NAME]
    queue = _logical_id(stack_json, "AWS::SQS::Queue", "QueueName", MIGRATIONS.queue_name)
    refs = {queue: "MIGRATIONS_QUEUE_URL", "AWS::Partition": "aws"}
    return json.loads(_resolve(props["DefinitionString"], refs))


def _wave_states(definition):
    return definition["States"]["Waves"]["ItemProcessor"]["States"]


def _tenant_states(definition):
    return _wave_states(definition)["Tenants"]["ItemProcessor"]["States"]


def test_waves_run_one_at_a_time_and_tenants_of_a_wave_together(definition):
    assert definition["StartAt"] == "Plan"
    assert definition["States"]["Waves"]["MaxConcurrency"] == 1
    assert _wave_states(definition)["Tenants"]["MaxConcurrency"] == WAVE_CONCURRENCY
    assert WAVE_CONCURRENCY == plan_lambda.MAX_WAVE_SIZE


def test_send_migration_waits_for_the_worker_callback(definition):
    send = _tenant_states(definition)["SendMigration"]
    assert send["Resource"] == "arn:aws:states:::sqs:sendMessage.waitForTaskToken"
    assert send["TimeoutSeconds"] == MIGRATION_TIMEOUT.to_seconds()
    body = send["Parameters"]["MessageBody"]
    # The CP-10 contract (work_queues.MIGRATION_FIELDS).
    assert {k.removesuffix(".$") for k in body} == {
        "tenant_id", "version", "sql_key", "task_token", "requested_at"
    }
    assert body["task_token.$"] == "$$.Task.Token"
    assert send["Catch"][0]["ErrorEquals"] == ["States.ALL"]
    assert send["Catch"][0]["Next"] == "NotMigrated"


def test_halting_fails_with_a_named_error(definition):
    choice = _wave_states(definition)["TooManyFailures?"]
    halt = _wave_states(definition)[choice["Choices"][0]["Next"]]
    assert halt["Type"] == "Fail"
    assert halt["Error"] == FAILURE_THRESHOLD_ERROR
    assert halt["CausePath"] == "$.summary"


# ---- runs in moto's interpreter -----------------------------------------------------------

# By construct id: the definition names each function by its logical id (Fn::GetAtt).
HANDLERS = {
    "PlanFunction": plan_lambda.lambda_handler,
    "EvaluateFunction": evaluate_lambda.lambda_handler,
}


def _handler(logical_id):
    (handler,) = [h for key, h in HANDLERS.items() if f"MigrationWorkflow{key}" in logical_id]
    return handler


def _lambda_by_queue(state, lambda_queue_url):
    """A LambdaInvoke Task turned into an SQS callback Task for the test's Lambda thread."""
    params = state["Parameters"]
    function = params["FunctionName"].rsplit(":", 1)[-1]
    body = {"function": function, "token.$": "$$.Task.Token"}
    if "Payload.$" in params:
        body["payload.$"] = params["Payload.$"]
    else:
        body["payload"] = params["Payload"]
    out = {k: v for k, v in state.items() if k not in ("Resource", "Parameters", "Retry")}
    out["Resource"] = "arn:aws:states:::sqs:sendMessage.waitForTaskToken"
    out["Parameters"] = {"QueueUrl": lambda_queue_url, "MessageBody": body}
    return out


def _patched(definition, migrations_url, lambda_url, timeout_seconds=3):
    d = copy.deepcopy(definition)
    d["States"]["Plan"] = _lambda_by_queue(d["States"]["Plan"], lambda_url)
    waves = _wave_states(d)
    waves["EvaluateWave"] = _lambda_by_queue(waves["EvaluateWave"], lambda_url)
    send = _tenant_states(d)["SendMigration"]
    send["Parameters"]["QueueUrl"] = migrations_url
    send["TimeoutSeconds"] = timeout_seconds
    return d


class Fakes:
    """The Lambda runner and the CL-11 worker, each a thread polling its queue."""

    def __init__(self, sqs, sfn, table, lambda_url, migrations_url, behaviour):
        self.sqs, self.sfn, self.table = sqs, sfn, table
        self.lambda_url, self.migrations_url = lambda_url, migrations_url
        self.behaviour = behaviour  # tenant_id -> "ok" | "fail" | "silent"
        self.messages: list[dict] = []  # every migration message, in order
        self.stop = threading.Event()
        self.threads = [threading.Thread(target=self._loop, args=(url, fn), daemon=True)
                        for url, fn in ((lambda_url, self._run_lambda),
                                        (migrations_url, self._migrate))]

    def __enter__(self):
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *exc):
        self.stop.set()
        for t in self.threads:
            t.join(timeout=5)

    def _loop(self, url, handle):
        while not self.stop.is_set():
            got = self.sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10,
                                           WaitTimeSeconds=0).get("Messages", [])
            for m in got:
                self.sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
                handle(json.loads(m["Body"]))
            if not got:
                time.sleep(0.05)

    def _run_lambda(self, body):
        try:
            result = _handler(body["function"])(body["payload"], None)
        except Exception as exc:  # the Lambda integration's error shape
            self.sfn.send_task_failure(taskToken=body["token"], error=type(exc).__name__,
                                       cause=str(exc))
            return
        self.sfn.send_task_success(taskToken=body["token"], output=json.dumps({"Payload": result}))

    def _migrate(self, body):
        self.messages.append(body)
        what = self.behaviour.get(body["tenant_id"], "ok")
        if what == "silent":  # no live owner: the message never gets an answer
            return
        if what == "fail":
            self.sfn.send_task_failure(taskToken=body["task_token"], error="MigrationFailed",
                                       cause="near \"altr\": syntax error")
            return
        # What CL-11 does after the commit: copy the version, then answer.
        self.table.update_item(Key={"tenant_id": body["tenant_id"]},
                               UpdateExpression="SET schema_ver = :v",
                               ExpressionAttributeValues={":v": body["version"]})
        self.sfn.send_task_success(
            taskToken=body["task_token"],
            output=json.dumps({"tenant_id": body["tenant_id"], "schema_ver": body["version"]}),
        )


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("TENANTS_TABLE_NAME", TENANTS_TABLE_NAME)
    monkeypatch.setenv("TENANT_BUCKET_NAME", BUCKET)
    with mock_aws(config={"stepfunctions": {"execute_state_machine": True}}):
        monkeypatch.setattr(plan_lambda, "s3", boto3.client("s3", region_name=REGION))
        monkeypatch.setattr(plan_lambda, "ddb", boto3.client("dynamodb", region_name=REGION))
        monkeypatch.setattr(evaluate_lambda, "ddb", boto3.client("dynamodb", region_name=REGION))
        boto3.client("s3", region_name=REGION).create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION}
        )
        table = boto3.resource("dynamodb", region_name=REGION).create_table(
            TableName=TENANTS_TABLE_NAME,
            KeySchema=[{"AttributeName": "tenant_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"},
                                  {"AttributeName": "status", "AttributeType": "S"}],
            GlobalSecondaryIndexes=[{
                "IndexName": "ByStatus",
                "KeySchema": [{"AttributeName": "status", "KeyType": "HASH"},
                              {"AttributeName": "tenant_id", "KeyType": "RANGE"}],
                "Projection": {"ProjectionType": "ALL"},
            }],
            BillingMode="PAY_PER_REQUEST",
        )
        sqs = boto3.client("sqs", region_name=REGION)
        yield {
            "table": table,
            "sqs": sqs,
            "sfn": boto3.client("stepfunctions", region_name=REGION),
            "s3": boto3.client("s3", region_name=REGION),
            "migrations_url": sqs.create_queue(QueueName=MIGRATIONS.queue_name)["QueueUrl"],
            "lambda_url": sqs.create_queue(QueueName="test-lambda-proxy")["QueueUrl"],
        }


def _tenants(aws, *ids, status="ACTIVE", schema_ver=0):
    for tenant_id in ids:
        aws["table"].put_item(Item={"tenant_id": tenant_id, "status": status,
                                    "schema_ver": schema_ver, "created_at": "x",
                                    "updated_at": "x"})


def _run(aws, definition, execution_input, behaviour=None) -> tuple[dict, list[dict]]:
    d = _patched(definition, aws["migrations_url"], aws["lambda_url"])
    arn = aws["sfn"].create_state_machine(
        name="migrate", definition=json.dumps(d), roleArn=ROLE
    )["stateMachineArn"]
    with Fakes(aws["sqs"], aws["sfn"], aws["table"], aws["lambda_url"],
               aws["migrations_url"], behaviour or {}) as fakes:
        execution = aws["sfn"].start_execution(
            stateMachineArn=arn, input=json.dumps(execution_input)
        )["executionArn"]
        for _ in range(600):
            result = aws["sfn"].describe_execution(executionArn=execution)
            if result["status"] != "RUNNING":
                return result, fakes.messages
            time.sleep(0.05)
    raise AssertionError("execution did not finish")


def _ver(aws, tenant_id):
    return int(aws["table"].get_item(Key={"tenant_id": tenant_id})["Item"]["schema_ver"])


def test_rollout_uploads_sql_and_migrates_canary_then_waves(aws, definition):
    _tenants(aws, "acme", "globex", "initech", "umbrella", "wayne")
    result, messages = _run(aws, definition, {"version": 1, "sql": SQL, "wave_size": 2})

    assert result["status"] == "SUCCEEDED", result
    out = json.loads(result["output"])
    assert out["version"] == 1 and out["sql_key"] == "migrations/v1/up.sql"
    assert [(w["wave"], w["canary"], w["migrated"]) for w in out["waves"]] == [
        (0, True, ["acme"]),
        (1, False, ["globex", "initech"]),
        (2, False, ["umbrella", "wayne"]),
    ]
    body = aws["s3"].get_object(Bucket=BUCKET, Key="migrations/v1/up.sql")["Body"].read()
    assert body.decode() == SQL
    # The canary's message went out before any other tenant's.
    assert messages[0]["tenant_id"] == "acme"
    assert {m["sql_key"] for m in messages} == {"migrations/v1/up.sql"}
    assert all(m["task_token"] and m["requested_at"] for m in messages)
    assert [_ver(aws, t) for t in ("acme", "globex", "initech", "umbrella", "wayne")] == [1] * 5


def test_failed_canary_halts_before_any_other_tenant(aws, definition):
    _tenants(aws, "acme", "globex", "initech")
    result, messages = _run(aws, definition, {"version": 1, "sql": SQL},
                            behaviour={"acme": "fail"})

    assert result["status"] == "FAILED"
    assert result["error"] == FAILURE_THRESHOLD_ERROR
    assert "canary wave" in result["cause"] and "acme (MigrationFailed)" in result["cause"]
    assert [m["tenant_id"] for m in messages] == ["acme"]
    assert [_ver(aws, t) for t in ("acme", "globex", "initech")] == [0, 0, 0]


def test_wave_within_threshold_goes_on(aws, definition):
    _tenants(aws, "acme", "b-one", "b-two", "b-three", "b-four", "c-one")
    result, _ = _run(
        aws, definition,
        {"version": 1, "sql": SQL, "wave_size": 4, "failure_threshold_pct": 25},
        behaviour={"b-two": "fail"},
    )

    assert result["status"] == "SUCCEEDED", result
    waves = json.loads(result["output"])["waves"]
    assert [w["max_failures"] for w in waves] == [0, 1, 0]
    assert [f["tenant_id"] for f in waves[1]["failed"]] == ["b-two"]
    assert waves[2]["migrated"] == ["c-one"]
    assert _ver(aws, "b-two") == 0


def test_tenant_without_answer_times_out_and_counts_as_failed(aws, definition):
    _tenants(aws, "acme", "globex", "initech")
    result, _ = _run(aws, definition, {"version": 1, "sql": SQL, "canary_count": 0},
                     behaviour={"globex": "silent"})

    assert result["status"] == "FAILED"
    assert "globex (States.Timeout)" in result["cause"]


def test_retry_of_one_tenant_reuses_the_uploaded_sql(aws, definition):
    _tenants(aws, "acme", schema_ver=1)
    _tenants(aws, "globex")
    aws["s3"].put_object(Bucket=BUCKET, Key="migrations/v1/up.sql", Body=SQL.encode())

    result, messages = _run(aws, definition, {"version": 1, "tenants": ["globex", "acme"]})

    assert result["status"] == "SUCCEEDED", result
    out = json.loads(result["output"])
    assert out["uploaded"] is False
    assert [m["tenant_id"] for m in messages] == ["globex"]
    assert out["skipped"] == [{"tenant_id": "acme", "schema_ver": 1,
                               "reason": "already_at_version"}]


def test_changed_sql_for_an_existing_version_is_refused(aws, definition):
    _tenants(aws, "acme")
    aws["s3"].put_object(Bucket=BUCKET, Key="migrations/v1/up.sql", Body=b"select 1")

    result, messages = _run(aws, definition, {"version": 1, "sql": SQL})

    assert result["status"] == "FAILED"
    assert result["error"] == "MigrationConflict"
    assert messages == []


def test_nothing_to_migrate_succeeds_with_no_waves(aws, definition):
    _tenants(aws, "acme", schema_ver=1)
    result, messages = _run(aws, definition, {"version": 1, "sql": SQL})

    assert result["status"] == "SUCCEEDED", result
    assert json.loads(result["output"])["waves"] == []
    assert messages == []


def test_misspelled_canary_fails_before_any_message(aws, definition):
    _tenants(aws, "acme", "globex")
    result, messages = _run(aws, definition, {"version": 1, "sql": SQL, "canary": ["acmee"]})

    assert result["status"] == "FAILED"
    assert result["error"] == "CanaryNotEligible"
    assert messages == []


def test_plan_retries_an_upload_in_progress(definition):
    retried = [r["ErrorEquals"] for r in definition["States"]["Plan"]["Retry"]]
    assert ["UploadInProgress"] in retried
