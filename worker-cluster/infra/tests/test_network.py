"""Synth-only tests for the CL-01 network. No AWS credentials needed."""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from worker_cluster.worker_cluster_stack import WorkerClusterStack


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = WorkerClusterStack(app, "TestStack")
    return Template.from_stack(stack)


def test_private_subnet_plus_alb_only_subnet_in_another_az(template):
    template.resource_count_is("AWS::EC2::VPC", 1)
    subnets = template.find_resources("AWS::EC2::Subnet")
    assert len(subnets) == 2
    assert all(s["Properties"]["MapPublicIpOnLaunch"] is False for s in subnets.values())
    # An ALB needs two AZs (CL-08); everything else stays in the first one.
    azs = {repr(s["Properties"]["AvailabilityZone"]) for s in subnets.values()}
    assert len(azs) == 2


def test_endpoints_stay_in_the_workers_subnet_only(template):
    interface = template.find_resources(
        "AWS::EC2::VPCEndpoint", {"Properties": {"VpcEndpointType": "Interface"}}
    )
    for endpoint in interface.values():
        assert len(endpoint["Properties"]["SubnetIds"]) == 1


def test_no_internet_access(template):
    template.resource_count_is("AWS::EC2::InternetGateway", 0)
    template.resource_count_is("AWS::EC2::NatGateway", 0)


def test_only_the_agreed_endpoints(template):
    # S3 + DynamoDB gateways; ECR API, ECR Docker, Logs, X-Ray (CL-14), SQS and Step
    # Functions (CL-11) interfaces.
    template.resource_count_is("AWS::EC2::VPCEndpoint", 8)
    interface = template.find_resources(
        "AWS::EC2::VPCEndpoint", {"Properties": {"VpcEndpointType": "Interface"}}
    )
    assert len(interface) == 6
    services = repr([e["Properties"]["ServiceName"] for e in interface.values()])
    for name in ("xray", "sqs", "states"):
        assert name in services
