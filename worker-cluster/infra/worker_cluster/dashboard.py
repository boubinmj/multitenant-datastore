"""CL-14: one CloudWatch dashboard with every per-tenant metric.

The metrics come from EMF log lines (service/app/metrics.py), so their TenantId values
aren't known at deploy time. Each graph uses a SEARCH expression, which draws one line per
tenant that has sent data in the dashboard's time range.
"""

from aws_cdk import Duration, Stack
from aws_cdk import aws_cloudwatch as cw
from constructs import Construct

ROUTER_NAMESPACE = "mtdb/router"
WORKER_NAMESPACE = "mtdb/worker"
BACKUPS_NAMESPACE = "mtdb/backups"
PERIOD = Duration.minutes(1)


def _per_tenant(namespace: str, metric: str, stat: str, label: str = "") -> cw.MathExpression:
    return cw.MathExpression(
        expression=(
            f"SEARCH('{{{namespace},TenantId}} MetricName=\"{metric}\"', '{stat}', "
            f"{int(PERIOD.to_seconds())})"
        ),
        using_metrics={},
        # Dynamic label: each line is named after its tenant.
        label=label or "${PROP('Dim.TenantId')}",
        period=PERIOD,
    )


def _graph(title: str, *lines: cw.MathExpression, unit: str = "") -> cw.GraphWidget:
    return cw.GraphWidget(
        title=title,
        left=list(lines),
        left_y_axis=cw.YAxisProps(label=unit, show_units=False, min=0),
        width=12,
        height=6,
    )


class TenantDashboard(Construct):
    def __init__(self, scope: Construct, construct_id: str) -> None:
        super().__init__(scope, construct_id)

        stack = Stack.of(self)
        self.dashboard = cw.Dashboard(
            self,
            "Dashboard",
            dashboard_name=f"{stack.stack_name}-tenants",
            default_interval=Duration.hours(1),
        )
        self.dashboard.add_widgets(
            cw.TextWidget(
                markdown=(
                    "### mtdb tenants (CL-14)\n"
                    "One line per tenant. Router = what clients see, worker = time in SQLite. "
                    "Traces: X-Ray > Trace Map, services `tenant-router` and `tenant-worker`."
                ),
                width=24,
                height=2,
            )
        )
        self.dashboard.add_widgets(
            _graph(
                "Latency p95 at the router (ms)",
                _per_tenant(ROUTER_NAMESPACE, "LatencyMs", "p95", ""),
                unit="ms",
            ),
            _graph(
                "Latency p95 in the worker (ms)",
                _per_tenant(WORKER_NAMESPACE, "LatencyMs", "p95", ""),
                unit="ms",
            ),
        )
        self.dashboard.add_widgets(
            _graph(
                "Requests per minute (router)",
                _per_tenant(ROUTER_NAMESPACE, "Requests", "Sum", ""),
            ),
            _graph(
                "5xx errors per minute (router)",
                _per_tenant(ROUTER_NAMESPACE, "Errors", "Sum", ""),
            ),
        )
        self.dashboard.add_widgets(
            _graph(
                "Database size (bytes, incl. WAL)",
                _per_tenant(WORKER_NAMESPACE, "DatabaseBytes", "Maximum", ""),
                unit="bytes",
            ),
            _graph(
                "Replication lag (s)",
                _per_tenant(WORKER_NAMESPACE, "ReplicationLagSeconds", "Maximum", ""),
                unit="s",
            ),
        )
        self.dashboard.add_widgets(
            _graph(
                "Lease age (s since this worker took it)",
                _per_tenant(WORKER_NAMESPACE, "LeaseAgeSeconds", "Maximum", ""),
                unit="s",
            ),
            _graph(
                "Lease time remaining (s)",
                _per_tenant(WORKER_NAMESPACE, "LeaseRemainingSeconds", "Minimum", ""),
                unit="s",
            ),
        )
        # CL-13's verifier emits without dimensions: one series for all tenants.
        self.dashboard.add_widgets(
            cw.SingleValueWidget(
                title="Nightly backup check (CL-13), in the selected range",
                metrics=[
                    cw.Metric(
                        namespace=BACKUPS_NAMESPACE,
                        metric_name="RestoreSeconds",
                        statistic="Maximum",
                        label="Slowest restore (s)",
                    ),
                    cw.Metric(
                        namespace=BACKUPS_NAMESPACE,
                        metric_name="VerifyFailed",
                        statistic="Sum",
                        label="Failed checks",
                    ),
                ],
                set_period_to_time_range=True,
                width=12,
                height=4,
            ),
        )
