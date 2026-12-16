"""Synth-only tests for CL-14: X-Ray sidecars and the tenant dashboard."""

import json

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from worker_cluster.worker_cluster_stack import WorkerClusterStack


@pytest.fixture(scope="module")
def template() -> Template:
    return Template.from_stack(WorkerClusterStack(cdk.App(), "TestStack"))


def _task_definition_with(template: Template, app_container: str) -> dict:
    task_defs = template.find_resources("AWS::ECS::TaskDefinition")
    matches = [
        t["Properties"]["ContainerDefinitions"]
        for t in task_defs.values()
        if any(c["Name"] == app_container for c in t["Properties"]["ContainerDefinitions"])
    ]
    assert len(matches) == 1
    return {c["Name"]: c for c in matches[0]}


@pytest.mark.parametrize("app_container", ["Worker", "Router"])
def test_app_and_xray_daemon_side_by_side(template, app_container):
    containers = _task_definition_with(template, app_container)
    assert set(containers) == {app_container, "XRayDaemon"}

    daemon = containers["XRayDaemon"]
    assert daemon["Essential"] is False  # lost traces never stop the app
    assert {"ContainerPort": 2000, "Protocol": "udp"} == {
        k: daemon["PortMappings"][0][k] for k in ("ContainerPort", "Protocol")
    }

    env = {e["Name"]: e["Value"] for e in containers[app_container]["Environment"]}
    assert env["XRAY_ENABLED"] == "1"


def test_verifier_has_no_daemon(template):
    containers = _task_definition_with(template, "Verifier")
    assert "XRayDaemon" not in containers


def test_worker_and_router_roles_may_upload_traces(template):
    roles = template.find_resources("AWS::IAM::Role")
    with_xray = [
        name
        for name, role in roles.items()
        if "AWSXRayDaemonWriteAccess" in json.dumps(role["Properties"].get("ManagedPolicyArns"))
    ]
    assert sorted(n.split("TaskRole")[0] for n in with_xray) == ["Router", "Workers"]


def test_dashboard_graphs_every_per_tenant_metric(template):
    dashboards = template.find_resources("AWS::CloudWatch::Dashboard")
    assert len(dashboards) == 1
    body = json.dumps(next(iter(dashboards.values()))["Properties"]["DashboardBody"])
    for metric in (
        "LatencyMs",
        "Errors",
        "DatabaseBytes",
        "ReplicationLagSeconds",
        "LeaseAgeSeconds",
        "LeaseRemainingSeconds",
    ):
        assert metric in body
    template.has_output("DashboardUrl", {})
