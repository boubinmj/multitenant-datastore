"""CDK synth tests for CP-10: migrations-q and maintenance-q, their DLQs, redrive and alarms."""

import json
from pathlib import Path

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.work_queues import (
    DLQ_ALARM_THRESHOLD,
    MAINTENANCE,
    MAINTENANCE_FIELDS,
    MAINTENANCE_JOBS,
    MAX_RECEIVE_COUNT,
    MIGRATION_FIELDS,
    MIGRATIONS,
    QUEUES,
)

DOC = Path(__file__).resolve().parents[3] / "docs" / "interfaces" / "work-queues.md"

FOURTEEN_DAYS = 14 * 24 * 3600
FOUR_DAYS = 4 * 24 * 3600


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region="us-east-2"))
    return Template.from_stack(stack)


def _queue(template: Template, name: str) -> tuple[str, dict]:
    found = template.find_resources("AWS::SQS::Queue", {"Properties": {"QueueName": name}})
    assert len(found) == 1, name
    return next(iter(found.items()))


def test_issue_names() -> None:
    # The names CP-11, CP-12, CL-11 and CL-12 refer to.
    assert MIGRATIONS.queue_name.endswith("migrations-q")
    assert MAINTENANCE.queue_name.endswith("maintenance-q")


def test_two_queues_and_two_dlqs(template: Template) -> None:
    template.resource_count_is("AWS::SQS::Queue", 4)
    names = {
        q["Properties"]["QueueName"] for q in template.find_resources("AWS::SQS::Queue").values()
    }
    assert names == {n for s in QUEUES for n in (s.queue_name, s.dlq_name)}


@pytest.mark.parametrize("spec", QUEUES, ids=lambda s: s.key)
def test_redrive_policy_points_at_own_dlq(template: Template, spec) -> None:
    dlq_id, _ = _queue(template, spec.dlq_name)
    _, queue = _queue(template, spec.queue_name)
    assert queue["Properties"]["RedrivePolicy"] == {
        "deadLetterTargetArn": {"Fn::GetAtt": [dlq_id, "Arn"]},
        "maxReceiveCount": MAX_RECEIVE_COUNT,
    }


@pytest.mark.parametrize("spec", QUEUES, ids=lambda s: s.key)
def test_dlq_only_accepts_its_own_queue(template: Template, spec) -> None:
    _, dlq = _queue(template, spec.dlq_name)
    policy = dlq["Properties"]["RedriveAllowPolicy"]
    assert policy["redrivePermission"] == "byQueue"
    (source,) = policy["sourceQueueArns"]
    assert json.dumps(source).endswith(f':{spec.queue_name}"]]}}')
    # A DLQ is never itself redriven anywhere.
    assert "RedrivePolicy" not in dlq["Properties"]


@pytest.mark.parametrize("spec", QUEUES, ids=lambda s: s.key)
def test_retention_long_poll_and_visibility(template: Template, spec) -> None:
    _, queue = _queue(template, spec.queue_name)
    _, dlq = _queue(template, spec.dlq_name)
    assert queue["Properties"]["MessageRetentionPeriod"] == FOUR_DAYS
    assert queue["Properties"]["ReceiveMessageWaitTimeSeconds"] == 20
    assert queue["Properties"]["VisibilityTimeout"] == spec.visibility_timeout.to_seconds()
    # Failed messages are kept as long as SQS allows, and longer than the source queue keeps
    # them (SQS keeps the original enqueue time on a standard queue's DLQ move).
    assert dlq["Properties"]["MessageRetentionPeriod"] == FOURTEEN_DAYS


def test_maintenance_jobs_get_longer_visibility_than_migrations() -> None:
    assert MAINTENANCE.visibility_timeout.to_seconds() > MIGRATIONS.visibility_timeout.to_seconds()


def test_all_queues_encrypted_and_tls_only(template: Template) -> None:
    for queue in template.find_resources("AWS::SQS::Queue").values():
        assert queue["Properties"]["SqsManagedSseEnabled"] is True
    policies = template.find_resources("AWS::SQS::QueuePolicy")
    assert len(policies) == 4
    for policy in policies.values():
        (statement,) = policy["Properties"]["PolicyDocument"]["Statement"]
        assert statement["Effect"] == "Deny"
        assert statement["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}


@pytest.mark.parametrize("spec", QUEUES, ids=lambda s: s.key)
def test_dlq_depth_alarm(template: Template, spec) -> None:
    dlq_id, _ = _queue(template, spec.dlq_name)
    template.has_resource_properties(
        "AWS::CloudWatch::Alarm",
        {
            "AlarmName": spec.alarm_name,
            "Namespace": "AWS/SQS",
            "MetricName": "ApproximateNumberOfMessagesVisible",
            "Dimensions": [{"Name": "QueueName", "Value": {"Fn::GetAtt": [dlq_id, "QueueName"]}}],
            "Statistic": "Maximum",
            "Threshold": DLQ_ALARM_THRESHOLD,
            "ComparisonOperator": "GreaterThanOrEqualToThreshold",
            "EvaluationPeriods": 1,
            "TreatMissingData": "notBreaching",
        },
    )


def test_one_message_is_enough_to_alarm() -> None:
    assert DLQ_ALARM_THRESHOLD == 1


@pytest.mark.parametrize("spec", QUEUES, ids=lambda s: s.key)
def test_url_and_arn_published_to_ssm(template: Template, spec) -> None:
    queue_id, _ = _queue(template, spec.queue_name)
    template.has_resource_properties(
        "AWS::SSM::Parameter",
        {"Name": spec.url_parameter, "Type": "String", "Value": {"Ref": queue_id}},
    )
    template.has_resource_properties(
        "AWS::SSM::Parameter",
        {
            "Name": spec.arn_parameter,
            "Type": "String",
            "Value": {"Fn::GetAtt": [queue_id, "Arn"]},
        },
    )
    assert spec.url_parameter.startswith("/mtdb/dev/control-plane/")


def test_outputs(template: Template) -> None:
    outputs = template.find_outputs("*")
    for prefix in ("WorkQueuesMigrations", "WorkQueuesMaintenance"):
        for name in ("QueueUrl", "QueueArn", "DlqUrl", "DlqArn"):
            assert any(k.startswith(prefix + name) for k in outputs), prefix + name


def test_only_the_migration_workflow_can_send(template: Template) -> None:
    # Producers and consumers add their own grants. In this stack only CP-11 does: SendMessage
    # on migrations-q, from the migration state machine's role. CP-12 is not built yet.
    machines = template.find_resources(
        "AWS::StepFunctions::StateMachine",
        {"Properties": {"StateMachineName": "mtdb-dev-migrate-tenants"}},
    )
    (machine,) = machines.values()
    role = machine["Properties"]["RoleArn"]["Fn::GetAtt"][0]
    for policy in template.find_resources("AWS::IAM::Policy").values():
        statements = policy["Properties"]["PolicyDocument"]["Statement"]
        sqs = [s for s in statements if "sqs:" in json.dumps(s["Action"])]
        if not sqs:
            continue
        assert policy["Properties"]["Roles"] == [{"Ref": role}]
        assert [s["Action"] for s in sqs] == ["sqs:SendMessage"]
        assert "Maintenance" not in json.dumps(sqs)
    template.has_resource_properties(
        "AWS::SQS::QueuePolicy",
        {"PolicyDocument": {"Statement": [Match.object_like({"Effect": "Deny"})]}},
    )


def test_message_contract_is_documented() -> None:
    doc = DOC.read_text()
    for spec in QUEUES:
        for name in (spec.queue_name, spec.dlq_name, spec.alarm_name, spec.url_parameter):
            assert name in doc, name
    for field in (*MIGRATION_FIELDS, *MAINTENANCE_FIELDS, *MAINTENANCE_JOBS):
        assert f"`{field}`" in doc, field


def test_runbook_never_bulk_redrives_migrations() -> None:
    # Migration messages carry a Step Functions task token that has usually expired by the time
    # they reach the DLQ; the runbook retries them through CP-11 instead.
    commands = [b for b in DOC.read_text().split("```")[1::2] if "start-message-move-task" in b]
    assert commands, "the maintenance DLQ keeps its bulk redrive"
    for block in commands:
        assert MIGRATIONS.dlq_name not in block
        assert MAINTENANCE.dlq_name in block
