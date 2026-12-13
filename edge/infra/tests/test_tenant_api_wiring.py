import aws_cdk as cdk
from aws_cdk.assertions import Template
from edge_api.edge_stack import EdgeStack

PARAM = "/mtdb/dev/control-plane/tenant-api-lambda-arn"


def _template(ctx):
    app = cdk.App(context=ctx)
    stack = EdgeStack(app, "T", env=cdk.Environment(account="123456789012", region="us-east-2"))
    return Template.from_stack(stack)


def _methods(t, kind):
    methods = t.find_resources("AWS::ApiGateway::Method").values()
    return [m for m in methods if m["Properties"].get("Integration", {}).get("Type") == kind]


def test_admin_routes_mocked_without_parameter():
    t = _template({"tenantApiArnParameter": None})
    assert _methods(t, "AWS_PROXY") == []


def test_admin_routes_call_tenant_api_lambda():
    t = _template({"tenantApiArnParameter": PARAM})
    assert len(_methods(t, "AWS_PROXY")) == 6  # list, create, get, delete, suspend, resume
    t.resource_count_is("AWS::Lambda::Permission", 6 * 2 + 2)  # 2 per admin route (stage + test-invoke) + authorizer + pre-token trigger
