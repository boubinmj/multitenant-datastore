"""Synth-only tests for the CL-08 tenant router and its ALB. No Docker or AWS needed."""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from worker_cluster.worker_cluster_stack import WorkerClusterStack


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = WorkerClusterStack(app, "TestStack")
    return Template.from_stack(stack)


def test_alb_is_internal_and_spans_two_subnets(template):
    albs = template.find_resources(
        "AWS::ElasticLoadBalancingV2::LoadBalancer",
        {"Properties": {"Scheme": "internal", "Type": "application"}},
    )
    assert len(albs) == 1
    (alb,) = albs.values()
    assert len(alb["Properties"]["Subnets"]) == 2


def test_alb_open_to_nobody_until_the_edge_adds_its_rule(template):
    for sg in template.find_resources("AWS::EC2::SecurityGroup").values():
        for rule in sg["Properties"].get("SecurityGroupIngress", []):
            assert rule.get("CidrIp") != "0.0.0.0/0"


def test_only_execute_reaches_the_router(template):
    template.has_resource_properties(
        "AWS::ElasticLoadBalancingV2::Listener",
        {
            "Port": 80,
            "DefaultActions": [
                Match.object_like(
                    {
                        "Type": "fixed-response",
                        "FixedResponseConfig": Match.object_like({"StatusCode": "404"}),
                    }
                )
            ],
        },
    )
    template.has_resource_properties(
        "AWS::ElasticLoadBalancingV2::ListenerRule",
        {
            "Conditions": Match.array_with(
                [
                    Match.object_like(
                        {
                            "Field": "path-pattern",
                            "PathPatternConfig": {"Values": ["/tenants/*/execute"]},
                        }
                    )
                ]
            ),
            "Actions": [Match.object_like({"Type": "forward"})],
        },
    )


def test_router_health_checked(template):
    template.has_resource_properties(
        "AWS::ElasticLoadBalancingV2::TargetGroup",
        {"Port": 8080, "HealthCheckPath": "/health", "TargetType": "ip"},
    )


def test_router_runs_worker_image_with_router_command(template):
    template.has_resource_properties(
        "AWS::ECS::TaskDefinition",
        {
            "ContainerDefinitions": Match.array_with(
                [
                    Match.object_like(
                        {"Name": "Router", "Command": Match.array_with(["app.router:app"])}
                    )
                ]
            )
        },
    )


def test_router_deploys_without_outage(template):
    template.has_resource_properties(
        "AWS::ECS::Service",
        {
            "DeploymentConfiguration": Match.object_like(
                {"MaximumPercent": 200, "MinimumHealthyPercent": 100}
            ),
        },
    )


def test_router_can_only_read_placement(template):
    template.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": [
                    Match.object_like({"Sid": "PlacementRead", "Action": "dynamodb:GetItem"})
                ]
            }
        },
    )


def test_outputs_edge_data_plane_context(template):
    template.has_output("EdgeDataPlaneContext", {})
