import aws_cdk as cdk
from aws_cdk.assertions import Match, Template
from edge_api.edge_stack import EdgeStack


def _template():
    app = cdk.App()
    stack = EdgeStack(app, "T", env=cdk.Environment(account="123456789012", region="us-east-2"))
    return Template.from_stack(stack)


def test_stage_has_json_access_logs_and_xray():
    _template().has_resource_properties("AWS::ApiGateway::Stage", {
        "TracingEnabled": True,
        "AccessLogSetting": {"Format": Match.string_like_regexp(r"\$context\.authorizer\.tenant_id")},
    })


def test_access_log_group_retention():
    _template().has_resource_properties(
        "AWS::Logs::LogGroup", {"LogGroupName": "/mtds/edge/api-access", "RetentionInDays": 14})


def test_authorizer_has_xray():
    _template().has_resource_properties("AWS::Lambda::Function", {
        "Description": Match.string_like_regexp("ID-03"), "TracingConfig": {"Mode": "Active"}})


def test_per_tenant_metric_filters():
    t = _template()
    t.resource_count_is("AWS::Logs::MetricFilter", 6)
    for name in ("Requests", "Errors4xx", "Errors5xx", "Throttled", "LatencyMs"):
        t.has_resource_properties("AWS::Logs::MetricFilter", {"MetricTransformations": [Match.object_like({
            "MetricNamespace": "MTDS/Edge",
            "MetricName": name,
            "Dimensions": [{"Key": "TenantId", "Value": "$.tenant_id"}],
        })]})


def test_dashboard_and_alarms():
    t = _template()
    t.has_resource_properties("AWS::CloudWatch::Dashboard", {"DashboardName": "mtds-edge"})
    t.resource_count_is("AWS::CloudWatch::Alarm", 3)
    t.has_resource_properties("AWS::CloudWatch::Alarm", {"AlarmName": "mtds-edge-authorizer-throttled"})


def test_api_gateway_account_role_for_logging():
    _template().resource_count_is("AWS::ApiGateway::Account", 1)
