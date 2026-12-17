"""Synth-only tests for the CL-03 worker service. No Docker or AWS credentials needed."""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from worker_cluster.worker_cluster_stack import WorkerClusterStack


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = WorkerClusterStack(app, "TestStack")
    return Template.from_stack(stack)


def test_one_private_task_never_two_at_once(template):
    template.has_resource_properties(
        "AWS::ECS::Service",
        {
            "DesiredCount": 1,
            "LaunchType": "FARGATE",
            "DeploymentConfiguration": Match.object_like(
                {"MaximumPercent": 100, "MinimumHealthyPercent": 0}
            ),
            "NetworkConfiguration": {
                "AwsvpcConfiguration": Match.object_like({"AssignPublicIp": "DISABLED"})
            },
        },
    )


def test_task_role_lists_only_its_prefixes(template):
    template.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": Match.array_with(
                    [
                        Match.object_like(
                            {
                                "Sid": "ListOwnPrefixes",
                                "Action": "s3:ListBucket",
                                "Condition": {
                                    "StringLike": {"s3:prefix": ["tenants/*", "migrations/*"]}
                                },
                            }
                        )
                    ]
                )
            }
        },
    )


def test_migrations_are_read_only(template):
    template.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": Match.array_with(
                    [Match.object_like({"Sid": "MigrationsReadOnly", "Action": "s3:GetObject"})]
                )
            }
        },
    )


def test_api_port_open_only_inside_vpc(template):
    template.has_resource_properties(
        "AWS::EC2::SecurityGroup",
        {
            "SecurityGroupIngress": [
                Match.object_like(
                    {
                        "FromPort": 8080,
                        "ToPort": 8080,
                        "CidrIp": {"Fn::GetAtt": [Match.any_value(), "CidrBlock"]},
                    }
                )
            ]
        },
    )


def test_litestream_can_delete_tenant_objects_for_retention(template):
    template.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": Match.array_with(
                    [
                        Match.object_like(
                            {
                                "Sid": "TenantDataReadWrite",
                                "Action": Match.array_with(["s3:DeleteObject"]),
                            }
                        )
                    ]
                )
            }
        },
    )


def test_container_gets_bucket_and_time_for_final_sync(template):
    template.has_resource_properties(
        "AWS::ECS::TaskDefinition",
        {
            "ContainerDefinitions": Match.array_with(
                [
                    Match.object_like(
                        {
                            "StopTimeout": 60,
                            "Environment": Match.array_with(
                                [
                                    Match.object_like({"Name": "TENANT_BUCKET_NAME"}),
                                    Match.object_like({"Name": "TENANT_BUCKET_REGION"}),
                                ]
                            ),
                        }
                    )
                ]
            )
        },
    )


# ---- CL-11: migrations ---------------------------------------------------------------------


def _statement(template, sid):
    for policy in template.find_resources("AWS::IAM::Policy").values():
        for statement in policy["Properties"]["PolicyDocument"]["Statement"]:
            if statement.get("Sid") == sid:
                return statement
    raise AssertionError(f"no statement {sid}")


def test_worker_consumes_the_migrations_queue(template):
    statement = _statement(template, "MigrationsQueue")
    assert sorted(statement["Action"]) == [
        "sqs:ChangeMessageVisibility",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes",
        "sqs:ReceiveMessage",
    ]
    assert "mtdb-dev-migrations-q" in repr(statement["Resource"])


def test_worker_answers_task_tokens(template):
    statement = _statement(template, "MigrationCallbacks")
    assert sorted(statement["Action"]) == [
        "states:SendTaskFailure",
        "states:SendTaskHeartbeat",
        "states:SendTaskSuccess",
    ]


def test_worker_may_only_write_schema_ver_on_tenants(template):
    statement = _statement(template, "TenantSchemaVersion")
    assert statement["Action"] == "dynamodb:UpdateItem"
    assert statement["Condition"]["ForAllValues:StringEquals"]["dynamodb:Attributes"] == [
        "tenant_id", "schema_ver", "updated_at",
    ]


def test_worker_gets_the_queue_url(template):
    containers = [
        c
        for td in template.find_resources("AWS::ECS::TaskDefinition").values()
        for c in td["Properties"]["ContainerDefinitions"]
        if c["Name"] == "Worker"
    ]
    [worker] = containers
    env = {e["Name"]: e["Value"] for e in worker["Environment"]}
    assert "mtdb-dev-migrations-q" in repr(env["MIGRATIONS_QUEUE_URL"])
