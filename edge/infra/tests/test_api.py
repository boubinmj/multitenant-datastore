import aws_cdk as cdk
from aws_cdk.assertions import Match, Template
from edge_api.edge_stack import EdgeStack
from lambdas.authorizer.handler import build_policy

ARN = "arn:aws:execute-api:us-east-2:1:abc/dev/POST/v1/query"
BASE = "arn:aws:execute-api:us-east-2:1:abc/dev"


def _template() -> Template:
    app = cdk.App()
    stack = EdgeStack(app, "T", env=cdk.Environment(account="123456789012", region="us-east-2"))
    return Template.from_stack(stack)


# ---- role-based route rules (authorizer policy) -------------------------

def _deny_resources(policy):
    return [s["Resource"] for s in policy["policyDocument"]["Statement"] if s["Effect"] == "Deny"]


def test_tenant_user_denied_admin_routes():
    p = build_policy("u", "Allow", ARN, {"tenant_id": "t"}, role="tenant_user")
    assert _deny_resources(p) == [[f"{BASE}/*/v1/admin/*"]]


def test_admin_denied_data_routes():
    p = build_policy("a", "Allow", ARN, {"role": "admin"}, role="admin")
    assert _deny_resources(p) == [[f"{BASE}/POST/v1/query", f"{BASE}/POST/v1/exec", f"{BASE}/POST/v1/batch"]]


def test_deny_policy_has_no_extra_statements():
    p = build_policy("u", "Deny", ARN, {}, role="tenant_user")
    assert len(p["policyDocument"]["Statement"]) == 1


# ---- API Gateway (ID-04) -------------------------------------------------

def test_api_and_dev_stage_exist():
    t = _template()
    t.has_resource_properties("AWS::ApiGateway::RestApi", {"Name": "mtds-api"})
    t.has_resource_properties("AWS::ApiGateway::Stage", {"StageName": "dev"})


def test_authorizer_is_token_type_with_short_cache():
    _template().has_resource_properties(
        "AWS::ApiGateway::Authorizer",
        {"Type": "TOKEN", "AuthorizerResultTtlInSeconds": 10},
    )


def test_every_method_uses_custom_authorizer():
    methods = _template().find_resources("AWS::ApiGateway::Method")
    for m in methods.values():
        if m["Properties"]["HttpMethod"] == "ANY":
            continue  # 404 catch-all needs no auth
        assert m["Properties"]["AuthorizationType"] == "CUSTOM"


def test_route_count():
    # 3 data routes + 6 admin routes + 3 catch-all (404: /, /{proxy+}, /v1/{proxy+})
    _template().resource_count_is("AWS::ApiGateway::Method", 12)


def test_data_routes_validate_body():
    _template().has_resource_properties(
        "AWS::ApiGateway::RequestValidator", {"ValidateRequestBody": True}
    )


# ---- error contract (ID-06) ---------------------------------------------

def test_error_contract_gateway_responses():
    t = _template()
    for rtype, status in [
        ("UNAUTHORIZED", "401"),
        ("ACCESS_DENIED", "403"),
        ("BAD_REQUEST_BODY", "400"),
        ("MISSING_AUTHENTICATION_TOKEN", "404"),
        ("THROTTLED", "429"),
    ]:
        t.has_resource_properties(
            "AWS::ApiGateway::GatewayResponse",
            {
                "ResponseType": rtype,
                "StatusCode": status,
                "ResponseTemplates": {"application/json": Match.string_like_regexp('"error": \\{"code"')},
            },
        )


def test_every_catch_all_has_the_404_mock():
    # Regression: "/" got a bare MOCK (no request template) -> 500 INTERNAL.
    methods = _template().find_resources("AWS::ApiGateway::Method", {"Properties": {"HttpMethod": "ANY"}})
    assert len(methods) == 3
    for m in methods.values():
        integration = m["Properties"]["Integration"]
        assert integration["RequestTemplates"] == {"application/json": '{"statusCode": 404}'}
        assert integration["IntegrationResponses"][0]["StatusCode"] == "404"


def test_unknown_routes_return_404():
    _template().has_resource_properties(
        "AWS::ApiGateway::Method",
        {
            "HttpMethod": "ANY",
            "Integration": {
                "IntegrationResponses": [
                    {"StatusCode": "404", "ResponseTemplates": {"application/json": Match.string_like_regexp("NOT_FOUND")}}
                ]
            },
        },
    )
