"""CP-13 control-plane observability: CDK synth assertions (no AWS needed).

Issue: tracing on every Lambda and state machine; alarms on replication lag > 5 s and on tenants
with no owner. Also: an SNS topic every alarm notifies, workflow / Lambda / failover alarms and
the dashboard.
"""

import json
from pathlib import Path

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from control_plane.control_plane_stack import ControlPlaneStack
from control_plane.observability import (
    ALARM_EMAIL_CONTEXT,
    ALARM_TOPIC_ARN_PARAMETER,
    ALARM_TOPIC_NAME,
    CONTROL_PLANE_NAMESPACE,
    DASHBOARD_NAME,
    FAILOVER_STARTED_ALARM_NAME,
    OWNER_CHECK_FUNCTION_NAME,
    REPLICATION_LAG_ALARM_NAME,
    REPLICATION_LAG_QUERY,
    REPLICATION_LAG_THRESHOLD_SECONDS,
    UNOWNED_TENANTS_ALARM_NAME,
    UNOWNED_TENANTS_METRIC,
    UNOWNED_TENANTS_MINUTES,
    function_alarm_name,
    state_machine_alarm_name,
)
from control_plane.placement_controller import (
    FAILOVER_ENABLED_CONTEXT,
    FAILOVER_STATE_MACHINE_NAME,
    REBALANCE_ENABLED_CONTEXT,
)
from control_plane.work_queues import QUEUES

DOC = Path(__file__).resolve().parents[3] / "docs" / "interfaces" / "control-plane-observability.md"
REGION = "us-east-2"


def _synth(context=None) -> dict:
    app = cdk.App(context=context or {})
    stack = ControlPlaneStack(app, "TestControlPlane", env=cdk.Environment(region=REGION))
    return Template.from_stack(stack).to_json()


@pytest.fixture(scope="module")
def stack_json() -> dict:
    return _synth()


def _resources(stack_json, type_) -> dict:
    return {k: r for k, r in stack_json["Resources"].items() if r["Type"] == type_}


def _alarms(stack_json) -> dict[str, dict]:
    return {
        r["Properties"]["AlarmName"]: r["Properties"]
        for r in _resources(stack_json, "AWS::CloudWatch::Alarm").values()
    }


def _function_names(stack_json) -> list[str]:
    return sorted(
        r["Properties"]["FunctionName"]
        for r in _resources(stack_json, "AWS::Lambda::Function").values()
        if isinstance(r["Properties"].get("FunctionName"), str)
    )


def _state_machine_names(stack_json) -> list[str]:
    return sorted(
        r["Properties"]["StateMachineName"]
        for r in _resources(stack_json, "AWS::StepFunctions::StateMachine").values()
    )


def _topic_id(stack_json) -> str:
    (topic_id,) = [
        k for k, r in _resources(stack_json, "AWS::SNS::Topic").items()
        if r["Properties"]["TopicName"] == ALARM_TOPIC_NAME
    ]
    return topic_id


# ---- tracing (the issue's first half) -------------------------------------------------------


def test_every_lambda_has_active_xray_tracing(stack_json):
    functions = _resources(stack_json, "AWS::Lambda::Function")
    assert functions
    for logical_id, fn in functions.items():
        assert fn["Properties"].get("TracingConfig") == {"Mode": "Active"}, logical_id


def test_every_state_machine_has_tracing(stack_json):
    machines = _resources(stack_json, "AWS::StepFunctions::StateMachine")
    assert len(machines) == 5
    for logical_id, sm in machines.items():
        assert sm["Properties"]["TracingConfiguration"] == {"Enabled": True}, logical_id


# ---- topic --------------------------------------------------------------------------------


def test_one_alarm_topic_and_no_email_by_default(stack_json):
    _topic_id(stack_json)
    assert not _resources(stack_json, "AWS::SNS::Subscription")


def test_email_subscription_from_context():
    stack_json = _synth({ALARM_EMAIL_CONTEXT: "oncall@example.com"})
    (sub,) = _resources(stack_json, "AWS::SNS::Subscription").values()
    assert sub["Properties"]["Protocol"] == "email"
    assert sub["Properties"]["Endpoint"] == "oncall@example.com"
    assert sub["Properties"]["TopicArn"] == {"Ref": _topic_id(stack_json)}


def test_topic_arn_in_ssm(stack_json):
    params = [
        p["Properties"] for p in _resources(stack_json, "AWS::SSM::Parameter").values()
        if p["Properties"]["Name"] == ALARM_TOPIC_ARN_PARAMETER
    ]
    assert params == [{**params[0], "Value": {"Ref": _topic_id(stack_json)}}]


def test_every_alarm_notifies_the_topic_on_alarm_and_ok(stack_json):
    topic = {"Ref": _topic_id(stack_json)}
    alarms = _alarms(stack_json)
    for spec in QUEUES:  # CP-10's alarms had no target until now
        assert spec.alarm_name in alarms
    for name, alarm in alarms.items():
        assert alarm["AlarmActions"] == [topic], name
        assert alarm["OKActions"] == [topic], name


# ---- alarms -------------------------------------------------------------------------------


def test_every_controller_lambda_has_an_errors_alarm(stack_json):
    names = _function_names(stack_json)
    assert OWNER_CHECK_FUNCTION_NAME in names
    assert "mtdb-dev-tenant-api" in names
    alarms = _alarms(stack_json)
    for name in names:
        alarm = alarms[function_alarm_name(name)]
        metrics = {m["Id"]: m for m in alarm["Metrics"]}
        assert metrics["errors"]["MetricStat"]["Metric"]["MetricName"] == "Errors"
        assert metrics["throttles"]["MetricStat"]["Metric"]["MetricName"] == "Throttles"
        assert alarm["Threshold"] == 1
        assert alarm["TreatMissingData"] == "notBreaching"


def test_every_workflow_has_a_failed_or_timed_out_alarm(stack_json):
    names = _state_machine_names(stack_json)
    assert names == [
        "mtdb-dev-delete-tenant",
        "mtdb-dev-migrate-tenants",
        "mtdb-dev-placement-failover",
        "mtdb-dev-placement-rebalance",
        "mtdb-dev-provision-tenant",
    ]
    alarms = _alarms(stack_json)
    for name in names:
        alarm = alarms[state_machine_alarm_name(name)]
        metrics = {m["Id"]: m for m in alarm["Metrics"]}
        assert metrics["failed"]["MetricStat"]["Metric"]["MetricName"] == "ExecutionsFailed"
        assert metrics["timedOut"]["MetricStat"]["Metric"]["MetricName"] == "ExecutionsTimedOut"
        (expr,) = [m for m in alarm["Metrics"] if "Expression" in m]
        assert expr["Expression"] == "FILL(failed, 0) + FILL(timedOut, 0)"
        assert alarm["Threshold"] == 1


def test_failover_started_alarm(stack_json):
    alarm = _alarms(stack_json)[FAILOVER_STARTED_ALARM_NAME]
    assert alarm["MetricName"] == "ExecutionsStarted"
    assert alarm["Namespace"] == "AWS/States"
    (dim,) = alarm["Dimensions"]
    assert dim["Name"] == "StateMachineArn"
    (failover_id,) = [
        k for k, r in _resources(stack_json, "AWS::StepFunctions::StateMachine").items()
        if r["Properties"]["StateMachineName"] == FAILOVER_STATE_MACHINE_NAME
    ]
    assert dim["Value"] == {"Ref": failover_id}
    assert alarm["Threshold"] == 1
    # Rebalance runs on a schedule once on: its starts are on the dashboard, not paged.
    assert "mtdb-dev-placement-rebalance-started" not in _alarms(stack_json)


def test_unowned_tenants_alarm(stack_json):
    alarm = _alarms(stack_json)[UNOWNED_TENANTS_ALARM_NAME]
    (metric,) = alarm["Metrics"]
    assert metric["MetricStat"] == {
        "Metric": {"MetricName": UNOWNED_TENANTS_METRIC, "Namespace": CONTROL_PLANE_NAMESPACE},
        "Period": 60,
        "Stat": "Maximum",
    }
    assert alarm["Threshold"] == 1
    assert alarm["ComparisonOperator"] == "GreaterThanOrEqualToThreshold"
    assert alarm["EvaluationPeriods"] == alarm["DatapointsToAlarm"] == UNOWNED_TENANTS_MINUTES
    # The check reports every minute, zero included: no data means the check is broken.
    assert alarm["TreatMissingData"] == "breaching"


def test_replication_lag_alarm_above_five_seconds(stack_json):
    alarm = _alarms(stack_json)[REPLICATION_LAG_ALARM_NAME]
    assert REPLICATION_LAG_THRESHOLD_SECONDS == 5
    assert alarm["Threshold"] == 5
    assert alarm["ComparisonOperator"] == "GreaterThanThreshold"
    (query,) = alarm["Metrics"]
    assert query["Expression"] == REPLICATION_LAG_QUERY
    assert 'SCHEMA("mtdb/worker", TenantId)' in query["Expression"]
    assert "MAX(ReplicationLagSeconds)" in query["Expression"]
    assert alarm["TreatMissingData"] == "notBreaching"


def test_alarm_names_are_unique(stack_json):
    names = [
        r["Properties"]["AlarmName"]
        for r in _resources(stack_json, "AWS::CloudWatch::Alarm").values()
    ]
    assert len(names) == len(set(names))
    # One per Lambda and per workflow, failover started, unowned, lag and the two DLQs.
    expected = len(_function_names(stack_json)) + len(_state_machine_names(stack_json)) + 5
    assert len(names) == expected


# ---- owner check --------------------------------------------------------------------------


def _owner_check(stack_json) -> tuple[str, dict]:
    (found,) = [
        (k, r["Properties"]) for k, r in _resources(stack_json, "AWS::Lambda::Function").items()
        if r["Properties"].get("FunctionName") == OWNER_CHECK_FUNCTION_NAME
    ]
    return found


def test_owner_check_runs_every_minute_and_is_on(stack_json):
    fn_id, fn = _owner_check(stack_json)
    assert fn["Handler"] == "placement.owner_check.lambda_handler"
    assert "VpcConfig" not in fn
    rules = [
        r["Properties"] for r in _resources(stack_json, "AWS::Events::Rule").values()
        if r["Properties"].get("ScheduleExpression") == "rate(1 minute)"
    ]
    (rule,) = rules
    assert rule["State"] == "ENABLED"
    (target,) = rule["Targets"]
    assert target["Arn"] == {"Fn::GetAtt": [fn_id, "Arn"]}


def test_owner_check_only_reads_the_tables(stack_json):
    fn_id, fn = _owner_check(stack_json)
    role = fn["Role"]["Fn::GetAtt"][0]
    actions = set()
    for policy in _resources(stack_json, "AWS::IAM::Policy").values():
        if {"Ref": role} in policy["Properties"]["Roles"]:
            for statement in policy["Properties"]["PolicyDocument"]["Statement"]:
                a = statement["Action"]
                actions.update(a if isinstance(a, list) else [a])
    dynamodb = {a for a in actions if a.startswith("dynamodb:")}
    assert {"dynamodb:Query", "dynamodb:Scan", "dynamodb:GetItem"} <= dynamodb
    assert not dynamodb & {"dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"}


def test_failover_and_rebalance_stay_off(stack_json):
    # CP-13 must not switch them on: both wait for the workers' adopt / drain.
    for rule in _resources(stack_json, "AWS::Events::Rule").values():
        props = rule["Properties"]
        if props.get("ScheduleExpression") == "rate(10 minutes)" or "EventPattern" in props:
            assert props["State"] == "DISABLED"
    assert FAILOVER_ENABLED_CONTEXT and REBALANCE_ENABLED_CONTEXT  # the switches still exist


# ---- dashboard and docs -------------------------------------------------------------------


def test_dashboard(stack_json):
    (dashboard,) = _resources(stack_json, "AWS::CloudWatch::Dashboard").values()
    props = dashboard["Properties"]
    assert props["DashboardName"] == DASHBOARD_NAME
    body = json.dumps(props["DashboardBody"])
    for needle in ("ExecutionsStarted", "Errors", "Throttles", UNOWNED_TENANTS_METRIC,
                   "ReplicationLagSeconds", "ApproximateNumberOfMessagesVisible"):
        assert needle in body, needle
    # The alarm status widget lists every alarm.
    for logical_id in _resources(stack_json, "AWS::CloudWatch::Alarm"):
        assert logical_id in body, logical_id


def test_doc_names_every_alarm_and_switch(stack_json):
    doc = DOC.read_text()
    for name in (ALARM_TOPIC_NAME, ALARM_EMAIL_CONTEXT, ALARM_TOPIC_ARN_PARAMETER, DASHBOARD_NAME,
                 OWNER_CHECK_FUNCTION_NAME, FAILOVER_STARTED_ALARM_NAME,
                 UNOWNED_TENANTS_ALARM_NAME, REPLICATION_LAG_ALARM_NAME,
                 UNOWNED_TENANTS_METRIC, CONTROL_PLANE_NAMESPACE):
        assert name in doc, name
    for spec in QUEUES:
        assert spec.alarm_name in doc, spec.alarm_name
