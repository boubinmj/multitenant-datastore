from decimal import Decimal

import aws_cdk as cdk
from aws_cdk.assertions import Template
from edge_api import tenant_usage
from edge_api.edge_stack import EdgeStack
from lambdas.authorizer.handler import build_policy, usage_key_for

ARN = "arn:aws:execute-api:us-east-2:1:abc/dev/POST/v1/query"


def _template() -> Template:
    app = cdk.App()
    stack = EdgeStack(app, "T", env=cdk.Environment(account="123456789012", region="us-east-2"))
    return Template.from_stack(stack)


def test_usage_key_same_in_authorizer_and_tool():
    for t in ("tenant-a", "x"):
        assert usage_key_for(t) == tenant_usage.usage_key_for(t)
    assert len(usage_key_for("x")) >= 20  # API Gateway minimum key length


def test_tenant_allow_carries_usage_key():
    p = build_policy("u", "Allow", ARN, {"tenant_id": "tenant-a"}, role="tenant_user")
    assert p["usageIdentifierKey"] == usage_key_for("tenant-a")


def test_admin_and_deny_have_no_usage_key():
    assert "usageIdentifierKey" not in build_policy("a", "Allow", ARN, {"role": "admin"}, role="admin")
    assert "usageIdentifierKey" not in build_policy("u", "Deny", ARN, {"tenant_id": "t"}, role="tenant_user")


def test_limits_from_quota():
    item = {"quota": {"requests_per_sec": Decimal("2"), "burst": Decimal("4"), "requests_per_day": Decimal("1000")}}
    assert tenant_usage.limits_from_item(item) == {"rate": 2.0, "burst": 4, "per_day": 1000}


def test_limits_defaults():
    assert tenant_usage.limits_from_item({}) == {"rate": 10.0, "burst": 20, "per_day": 100000}


def test_api_key_source_is_authorizer():
    _template().has_resource_properties("AWS::ApiGateway::RestApi", {"ApiKeySourceType": "AUTHORIZER"})


def test_only_data_routes_are_metered():
    methods = _template().find_resources("AWS::ApiGateway::Method")
    metered = [m for m in methods.values() if m["Properties"].get("ApiKeyRequired")]
    assert len(metered) == 3


def test_unprovisioned_tenant_error():
    _template().has_resource_properties(
        "AWS::ApiGateway::GatewayResponse", {"ResponseType": "INVALID_API_KEY", "StatusCode": "403"}
    )
