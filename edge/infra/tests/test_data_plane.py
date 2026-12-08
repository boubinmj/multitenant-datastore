import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template
from edge_api.data_plane import DataPlaneConfig
from edge_api.edge_stack import EdgeStack

LISTENER = "arn:aws:elasticloadbalancing:us-east-2:123456789012:listener/app/mtds-router/abc/def"
CTX = {
    "albDns": "internal-mtds-router-123.us-east-2.elb.amazonaws.com",
    "targetArn": LISTENER,
    "vpcId": "vpc-0abc",
    "subnetIds": ["subnet-1", "subnet-2"],
    "albSecurityGroupId": "sg-0alb",
}


def _template(ctx=None):
    app = cdk.App(context={"dataPlane": ctx} if ctx else {})
    stack = EdgeStack(app, "T", env=cdk.Environment(account="123456789012", region="us-east-2"))
    return Template.from_stack(stack)


def _integrations(t, kind):
    methods = t.find_resources("AWS::ApiGateway::Method").values()
    return [m for m in methods if m["Properties"].get("Integration", {}).get("Type") == kind]


def test_off_by_default_routes_stay_mocked():
    t = _template()
    t.resource_count_is("AWS::ApiGatewayV2::VpcLink", 0)
    assert _integrations(t, "HTTP_PROXY") == []


def test_vpc_link_v2_in_router_subnets():
    _template(CTX).has_resource_properties(
        "AWS::ApiGatewayV2::VpcLink",
        {"Name": "mtds-edge-data-plane", "SubnetIds": ["subnet-1", "subnet-2"]},
    )


def test_query_and_exec_proxy_to_execute_with_tenant_from_token():
    t = _template(CTX)
    assert len(_integrations(t, "HTTP_PROXY")) == 2  # query + exec
    t.has_resource_properties("AWS::ApiGateway::Method", {"Integration": Match.object_like({
        "Type": "HTTP_PROXY",
        "ConnectionType": "VPC_LINK",
        "IntegrationTarget": "arn:aws:elasticloadbalancing:us-east-2:123456789012:loadbalancer/app/mtds-router/abc",
        "IntegrationHttpMethod": "POST",
        "Uri": f"http://{CTX['albDns']}:80/tenants/{{tenant_id}}/execute",
        "RequestParameters": {
            "integration.request.path.tenant_id": "context.authorizer.tenant_id",
            "integration.request.header.X-Tenant-Id": "context.authorizer.tenant_id",
            "integration.request.header.X-Request-Id": "context.requestId",
        },
    })})


def test_batch_returns_501_until_data_plane_has_it():
    _template(CTX).has_resource_properties("AWS::ApiGateway::Method", {"Integration": Match.object_like({
        "Type": "MOCK",
        "IntegrationResponses": [Match.object_like({
            "StatusCode": "501",
            "ResponseTemplates": {"application/json": Match.string_like_regexp("Batch is not supported")},
        })],
    })})


def test_batch_path_proxies_when_configured():
    t = _template({**CTX, "batchPath": "/tenants/{tenant_id}/batch"})
    assert len(_integrations(t, "HTTP_PROXY")) == 3


def test_alb_allows_vpc_link_in():
    _template(CTX).has_resource_properties(
        "AWS::EC2::SecurityGroupIngress",
        {"GroupId": "sg-0alb", "FromPort": 80, "ToPort": 80, "IpProtocol": "tcp"},
    )


def test_missing_keys_fail_loudly():
    with pytest.raises(ValueError, match="targetArn"):
        DataPlaneConfig.from_context({"albDns": "x", "vpcId": "v", "subnetIds": ["s"], "albSecurityGroupId": "g"})


def test_listener_arn_is_converted_to_load_balancer_arn():
    from edge_api.data_plane import load_balancer_arn
    lb = "arn:aws:elasticloadbalancing:us-east-2:1:loadbalancer/app/name/abc"
    assert load_balancer_arn("arn:aws:elasticloadbalancing:us-east-2:1:listener/app/name/abc/def") == lb
    assert load_balancer_arn(lb) == lb
