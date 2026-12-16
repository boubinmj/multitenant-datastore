"""Synth-only tests for the CL-13 nightly backup check."""

import json

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from worker_cluster.worker_cluster_stack import WorkerClusterStack


@pytest.fixture(scope="module")
def template() -> Template:
    return Template.from_stack(WorkerClusterStack(cdk.App(), "TestStack"))


def test_nightly_rule_runs_the_verifier_task(template):
    template.has_resource_properties(
        "AWS::Events::Rule",
        {
            "ScheduleExpression": "cron(0 7 * * ? *)",
            "Targets": [Match.object_like({"EcsParameters": Match.object_like({"LaunchType": "FARGATE"})})],
        },
    )
    template.has_resource_properties(
        "AWS::ECS::TaskDefinition",
        {
            "ContainerDefinitions": [
                Match.object_like({"Command": ["python", "-m", "app.verify_backups"]})
            ]
        },
    )


def test_verifier_can_only_read_backups(template):
    policies = template.find_resources("AWS::IAM::Policy")
    verifier = [
        p for name, p in policies.items() if name.startswith("BackupVerifierTaskRole")
    ]
    assert len(verifier) == 1
    actions = json.dumps(verifier[0]["Properties"]["PolicyDocument"]["Statement"])
    assert "s3:GetObject" in actions and "kms:Decrypt" in actions
    for write in ("s3:PutObject", "s3:DeleteObject", "kms:GenerateDataKey", "dynamodb:"):
        assert write not in actions


def test_alarm_on_failed_verification(template):
    template.has_resource_properties(
        "AWS::CloudWatch::Alarm",
        {"Namespace": "mtdb/backups", "MetricName": "VerifyFailed", "Threshold": 1},
    )
