"""ID-11: edge observability.

- Access logs (JSON, one line per request) -> /mtds/edge/api-access   [api.py]
- X-Ray on the API stage + authorizer Lambda                          [api.py, authorizer.py]
- Per-tenant metrics from the access logs (namespace MTDS/Edge, dimension TenantId)
- Dashboard "mtds-edge" + alarms (5xx, p99 latency, authorizer throttles)
"""

from aws_cdk import Aws, Duration
from aws_cdk import aws_apigateway as apigw
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from constructs import Construct

NAMESPACE = "MTDS/Edge"
DASHBOARD_NAME = "mtds-edge"
HAS_TENANT = '$.tenant_id != "-" && $.tenant_id != ""'

TENANT_METRICS = [
    ("Requests", "$.status > 0", "1", cw.Unit.COUNT),
    ("Errors4xx", "$.status >= 400 && $.status < 500", "1", cw.Unit.COUNT),
    ("Errors5xx", "$.status >= 500", "1", cw.Unit.COUNT),
    ("Throttled", "$.status = 429", "1", cw.Unit.COUNT),
    ("LatencyMs", "$.latency_ms >= 0", "$.latency_ms", cw.Unit.MILLISECONDS),
]

FIVE_MIN = Duration.minutes(5)
ONE_MIN = Duration.minutes(1)


def per_tenant(metric, stat):
    return cw.MathExpression(
        expression=f"SEARCH('{{{NAMESPACE},TenantId}} MetricName=\"{metric}\"', '{stat}', 60)",
        using_metrics={},
        label="",
        period=ONE_MIN,
    )


def _alarm(scope, cid, name, desc, metric, threshold, op):
    return cw.Alarm(
        scope,
        cid,
        alarm_name=name,
        alarm_description=desc,
        metric=metric,
        threshold=threshold,
        evaluation_periods=1,
        comparison_operator=op,
        treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
    )


class EdgeObservability(Construct):
    def __init__(self, scope: Construct, construct_id: str, *, api: apigw.RestApi,
                 access_logs: logs.ILogGroup, authorizer_function: _lambda.IFunction) -> None:
        super().__init__(scope, construct_id)

        for name, condition, value, unit in TENANT_METRICS:
            logs.MetricFilter(
                self,
                f"Tenant{name}",
                log_group=access_logs,
                metric_namespace=NAMESPACE,
                metric_name=name,
                filter_pattern=logs.FilterPattern.literal(f"{{ {HAS_TENANT} && {condition} }}"),
                metric_value=value,
                dimensions={"TenantId": "$.tenant_id"},
                unit=unit,
            )
        logs.MetricFilter(
            self,
            "Unauthenticated",
            log_group=access_logs,
            metric_namespace=NAMESPACE,
            metric_name="Unauthenticated",
            filter_pattern=logs.FilterPattern.literal("{ $.status = 401 }"),
            metric_value="1",
        )

        gte = cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD
        self.alarm_5xx = _alarm(self, "Api5xx", "mtds-edge-5xx", "Edge API >= 5 server errors in 5 min",
                                api.metric_server_error(period=FIVE_MIN, statistic="Sum"), 5, gte)
        self.alarm_latency = _alarm(self, "ApiLatencyP99", "mtds-edge-p99-latency", "Edge API p99 latency > 2 s",
                                    api.metric_latency(period=FIVE_MIN, statistic="p99"), 2000,
                                    cw.ComparisonOperator.GREATER_THAN_THRESHOLD)
        self.alarm_authorizer_throttles = _alarm(
            self, "AuthorizerThrottles", "mtds-edge-authorizer-throttled",
            "Authorizer Lambda throttled (account concurrency limit): all tenants get 503",
            authorizer_function.metric_throttles(period=FIVE_MIN, statistic="Sum"), 1, gte)

        self.dashboard = cw.Dashboard(self, "Dashboard", dashboard_name=DASHBOARD_NAME)
        self.dashboard.add_widgets(cw.TextWidget(
            markdown="# Multi-tenant datastore: edge\nAPI Gateway + authorizer. "
                     "Per-tenant metrics come from access logs (`MTDS/Edge`).",
            width=24, height=2))
        self.dashboard.add_widgets(cw.AlarmStatusWidget(
            title="Alarms",
            alarms=[self.alarm_5xx, self.alarm_latency, self.alarm_authorizer_throttles],
            width=24, height=3))
        self.dashboard.add_widgets(
            cw.GraphWidget(title="API: requests / 4xx / 5xx", width=12, left=[
                api.metric_count(period=ONE_MIN, statistic="Sum"),
                api.metric_client_error(period=ONE_MIN, statistic="Sum"),
                api.metric_server_error(period=ONE_MIN, statistic="Sum"),
            ]),
            cw.GraphWidget(title="API: latency p50 / p99 (ms)", width=12, left=[
                api.metric_latency(period=ONE_MIN, statistic="p50"),
                api.metric_latency(period=ONE_MIN, statistic="p99"),
            ]),
        )
        self.dashboard.add_widgets(
            cw.GraphWidget(title="Requests by tenant", width=8, left=[per_tenant("Requests", "Sum")]),
            cw.GraphWidget(title="4xx by tenant", width=8, left=[per_tenant("Errors4xx", "Sum")]),
            cw.GraphWidget(title="5xx by tenant", width=8, left=[per_tenant("Errors5xx", "Sum")]),
        )
        self.dashboard.add_widgets(
            cw.GraphWidget(title="Throttled (429) by tenant", width=8, left=[per_tenant("Throttled", "Sum")]),
            cw.GraphWidget(title="p99 latency by tenant (ms)", width=8, left=[per_tenant("LatencyMs", "p99")]),
            cw.GraphWidget(
                title="Authorizer: invocations / errors / throttles",
                width=8,
                left=[
                    authorizer_function.metric_invocations(period=ONE_MIN, statistic="Sum"),
                    authorizer_function.metric_errors(period=ONE_MIN, statistic="Sum"),
                    authorizer_function.metric_throttles(period=ONE_MIN, statistic="Sum"),
                ],
                right=[authorizer_function.metric_duration(period=ONE_MIN, statistic="p99")],
            ),
        )
        self.dashboard.add_widgets(cw.LogQueryWidget(
            title="Top tenants by errors",
            log_group_names=[access_logs.log_group_name],
            query_lines=[
                "fields tenant_id, status, error_code",
                "filter status >= 400",
                "stats count() as errors by tenant_id, status, error_code",
                "sort errors desc",
                "limit 20",
            ],
            width=24, height=6))

        self.dashboard_url = (
            f"https://{Aws.REGION}.console.aws.amazon.com/cloudwatch/home"
            f"?region={Aws.REGION}#dashboards:name={DASHBOARD_NAME}"
        )
