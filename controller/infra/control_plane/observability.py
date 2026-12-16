"""CP-13: control-plane observability. Alarms, where they notify, and one dashboard.

    every alarm in ControlPlaneStack ──► SNS topic mtdb-dev-control-plane-alarms
                                           └─► email (optional, CDK context `alarmEmail`)

Alarms (all notify on ALARM and on OK):

| Alarm | Fires when |
|---|---|
| `{state machine}-failed` | an execution FAILED or TIMED_OUT (one per workflow) |
| `{function}-errors` | a controller Lambda errored or was throttled (one per function) |
| `mtdb-dev-placement-failover-started` | a failover run started: a worker task stopped |
| `mtdb-dev-unowned-tenants` | an ACTIVE / SUSPENDED tenant had no live lease for 5 min |
| `mtdb-dev-replication-lag` | a tenant's replication lag stayed above 5 s for 2 min |
| `mtdb-dev-*-dlq-depth` | a work queue message landed in its DLQ (CP-10, now notifies) |

Tracing (the issue's other half) is already on: every controller Lambda has X-Ray active
tracing and every state machine has tracing enabled. tests/test_observability.py keeps it so.

Unowned tenants come from the owner check Lambda (`mtdb-dev-placement-owner-check`,
lambdas/placement/owner_check.py), which runs every minute, compares the tenants table with the
placement table and emits `mtdb/control-plane` `UnownedTenants`. A move or failover leaves a
tenant unowned briefly, hence the 5 minutes. The alarm treats missing data as breaching: no
datapoint means the check itself is broken, and then nobody would notice orphans either.

Replication lag is the workers' per-tenant `mtdb/worker` `ReplicationLagSeconds` (CL-14). The
TenantId values aren't known at deploy time, so the alarm uses a Metrics Insights query for the
worst tenant (MAX over all of them). No worker data (no tenants, cluster down) is not breaching:
the unowned-tenants alarm covers a cluster that is down.

The rebalance workflow has no "started" alarm: once its schedule is on it starts every 10
minutes, and only a failed run needs a person. Its runs are on the dashboard.

Lambdas, state machines and alarms are found by walking the stack (`Observability` is built
last), so a Lambda, workflow or alarm added earlier in the stack is covered without touching
this file.
"""

from pathlib import Path

from aws_cdk import CfnOutput, Duration, RemovalPolicy, Stack
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subscriptions
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from constructs import Construct, IConstruct

from control_plane.placement_controller import FAILOVER_STATE_MACHINE_NAME
from control_plane.work_queues import WorkQueue

SSM_PREFIX = "/mtdb/dev/control-plane"
NAME_PREFIX = "mtdb-dev-"

ALARM_TOPIC_NAME = "mtdb-dev-control-plane-alarms"
ALARM_TOPIC_ARN_PARAMETER = f"{SSM_PREFIX}/alarm-topic-arn"
ALARM_EMAIL_CONTEXT = "alarmEmail"
DASHBOARD_NAME = "mtdb-dev-control-plane"

# Workflow and Lambda alarms: one bad datapoint in a 5-minute window is enough.
ALARM_PERIOD = Duration.minutes(5)

# ---- owner check / unowned tenants ----
LAMBDAS_DIR = Path(__file__).resolve().parent.parent / "lambdas"
OTHER_LAMBDA_DIRS = ["tenant_api", "provision", "delete"]
OWNER_CHECK_FUNCTION_NAME = "mtdb-dev-placement-owner-check"
OWNER_CHECK_EVERY = Duration.minutes(1)
CONTROL_PLANE_NAMESPACE = "mtdb/control-plane"
UNOWNED_TENANTS_METRIC = "UnownedTenants"
UNOWNED_TENANTS_ALARM_NAME = "mtdb-dev-unowned-tenants"
# Minutes in a row with at least one unowned tenant. Longer than a move's adopt + rollback
# window would normally keep a tenant without an owner.
UNOWNED_TENANTS_MINUTES = 5

# ---- replication lag (CL-14 worker metric) ----
WORKER_NAMESPACE = "mtdb/worker"
REPLICATION_LAG_METRIC = "ReplicationLagSeconds"
REPLICATION_LAG_ALARM_NAME = "mtdb-dev-replication-lag"
REPLICATION_LAG_THRESHOLD_SECONDS = 5
# Workers report every 10 s; a single slow upload is not worth a page, two minutes in a row is.
REPLICATION_LAG_MINUTES = 2
REPLICATION_LAG_QUERY = (
    f'SELECT MAX({REPLICATION_LAG_METRIC}) FROM SCHEMA("{WORKER_NAMESPACE}", TenantId)'
)

FAILOVER_STARTED_ALARM_NAME = f"{FAILOVER_STATE_MACHINE_NAME}-started"


def state_machine_alarm_name(state_machine_name: str) -> str:
    return f"{state_machine_name}-failed"


def function_alarm_name(function_name: str) -> str:
    return f"{function_name}-errors"


def _fixed_name(value) -> str | None:
    """The name set on a resource if it is a plain string (our fixed `mtdb-dev-*` names)."""
    return value if isinstance(value, str) and value.startswith(NAME_PREFIX) else None


def controller_functions(scope: IConstruct) -> list[tuple[str, _lambda.Function]]:
    """(name, function) for every Lambda in the stack with a fixed mtdb-dev-* name."""
    out = []
    for node in scope.node.find_all():
        if isinstance(node, _lambda.Function):
            name = _fixed_name(node.node.default_child.function_name)
            if name:
                out.append((name, node))
    return sorted(out, key=lambda pair: pair[0])


def controller_state_machines(scope: IConstruct) -> list[tuple[str, sfn.StateMachine]]:
    out = []
    for node in scope.node.find_all():
        if isinstance(node, sfn.StateMachine):
            name = _fixed_name(node.node.default_child.state_machine_name)
            if name:
                out.append((name, node))
    return sorted(out, key=lambda pair: pair[0])


class Observability(Construct):
    """CP-13: alarm topic, alarms, the owner check and the control-plane dashboard.

    Build it last in the stack: it alarms on every Lambda and state machine already there.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        tenants_table: dynamodb.ITable,
        placement_table: dynamodb.ITable,
        work_queues: list[WorkQueue],
    ) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)

        # ---- where alarms go -------------------------------------------------------------
        self.topic = sns.Topic(
            self,
            "AlarmTopic",
            topic_name=ALARM_TOPIC_NAME,
            display_name="mtdb control-plane alarms",
        )
        email = self.node.try_get_context(ALARM_EMAIL_CONTEXT)
        if email:
            # AWS sends a confirmation mail first; nothing arrives until it is confirmed.
            self.topic.add_subscription(subscriptions.EmailSubscription(str(email)))

        # ---- owner check -----------------------------------------------------------------
        log_group = logs.LogGroup(
            self,
            "OwnerCheckLogs",
            log_group_name=f"/aws/lambda/{OWNER_CHECK_FUNCTION_NAME}",
            retention=logs.RetentionDays.TWO_WEEKS,
            removal_policy=RemovalPolicy.DESTROY,
        )
        self.owner_check = _lambda.Function(
            self,
            "OwnerCheckFunction",
            function_name=OWNER_CHECK_FUNCTION_NAME,
            runtime=_lambda.Runtime.PYTHON_3_13,
            architecture=_lambda.Architecture.X86_64,
            handler="placement.owner_check.lambda_handler",
            code=_lambda.Code.from_asset(
                str(LAMBDAS_DIR), exclude=["__pycache__", "*.pyc", *OTHER_LAMBDA_DIRS]
            ),
            memory_size=256,
            timeout=Duration.seconds(30),
            tracing=_lambda.Tracing.ACTIVE,
            log_group=log_group,
            environment={
                "TENANTS_TABLE_NAME": tenants_table.table_name,
                "PLACEMENT_TABLE_NAME": placement_table.table_name,
            },
            description="CP-13: count ACTIVE / SUSPENDED tenants with no live lease (metric)",
        )
        tenants_table.grant_read_data(self.owner_check)
        placement_table.grant_read_data(self.owner_check)
        self.owner_check_schedule = events.Rule(
            self,
            "OwnerCheckSchedule",
            description="CP-13: count tenants without an owner",
            schedule=events.Schedule.rate(OWNER_CHECK_EVERY),
            targets=[targets.LambdaFunction(self.owner_check, retry_attempts=0)],
        )

        # ---- alarms ----------------------------------------------------------------------
        functions = controller_functions(stack)
        state_machines = controller_state_machines(stack)

        self.state_machine_alarms: dict[str, cw.Alarm] = {}
        for name, state_machine in state_machines:
            self.state_machine_alarms[name] = cw.Alarm(
                self,
                f"Failed-{name}",
                alarm_name=state_machine_alarm_name(name),
                alarm_description=(
                    f"{name}: an execution failed or timed out. Step Functions console > "
                    f"{name} > Executions (filter Failed / Timed out); its X-Ray trace shows "
                    "which step."
                ),
                metric=cw.MathExpression(
                    expression="FILL(failed, 0) + FILL(timedOut, 0)",
                    using_metrics={
                        "failed": state_machine.metric_failed(period=ALARM_PERIOD),
                        "timedOut": state_machine.metric_timed_out(period=ALARM_PERIOD),
                    },
                    label="Failed + timed out",
                    period=ALARM_PERIOD,
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )

        self.function_alarms: dict[str, cw.Alarm] = {}
        for name, fn in functions:
            self.function_alarms[name] = cw.Alarm(
                self,
                f"Errors-{name}",
                alarm_name=function_alarm_name(name),
                alarm_description=(
                    f"{name}: an invocation errored (exception or timeout) or was throttled. "
                    f"Logs in /aws/lambda/{name}; a throttle means the account's concurrency "
                    "ran out."
                ),
                metric=cw.MathExpression(
                    expression="FILL(errors, 0) + FILL(throttles, 0)",
                    using_metrics={
                        "errors": fn.metric_errors(period=ALARM_PERIOD),
                        "throttles": fn.metric_throttles(period=ALARM_PERIOD),
                    },
                    label="Errors + throttles",
                    period=ALARM_PERIOD,
                ),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )

        failover = dict(state_machines).get(FAILOVER_STATE_MACHINE_NAME)
        self.failover_started_alarm = None
        if failover is not None:
            self.failover_started_alarm = cw.Alarm(
                self,
                "FailoverStarted",
                alarm_name=FAILOVER_STARTED_ALARM_NAME,
                alarm_description=(
                    "A worker task stopped and the failover workflow started to re-place its "
                    "tenants. Usually it heals itself; check the run in the Step Functions "
                    "console and why the task stopped (ECS > cluster > Tasks > Stopped)."
                ),
                metric=failover.metric_started(period=ALARM_PERIOD, statistic="Sum"),
                threshold=1,
                evaluation_periods=1,
                comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
                treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
            )

        unowned = cw.Metric(
            namespace=CONTROL_PLANE_NAMESPACE,
            metric_name=UNOWNED_TENANTS_METRIC,
            statistic="Maximum",
            period=Duration.minutes(1),
            label="Unowned tenants",
        )
        self.unowned_tenants_alarm = cw.Alarm(
            self,
            "UnownedTenants",
            alarm_name=UNOWNED_TENANTS_ALARM_NAME,
            alarm_description=(
                f"At least one ACTIVE or SUSPENDED tenant has had no live lease for "
                f"{UNOWNED_TENANTS_MINUTES} minutes: its requests get 503 TENANT_UNAVAILABLE. "
                f"Which ones: the `unowned` field in /aws/lambda/{OWNER_CHECK_FUNCTION_NAME}. "
                "Also fires when the owner check itself stops reporting. Runbook in "
                "docs/interfaces/control-plane-observability.md."
            ),
            metric=unowned,
            threshold=1,
            evaluation_periods=UNOWNED_TENANTS_MINUTES,
            datapoints_to_alarm=UNOWNED_TENANTS_MINUTES,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cw.TreatMissingData.BREACHING,
        )

        replication_lag = cw.MathExpression(
            expression=REPLICATION_LAG_QUERY,
            label="Worst tenant replication lag (s)",
            period=Duration.minutes(1),
        )
        self.replication_lag_alarm = cw.Alarm(
            self,
            "ReplicationLag",
            alarm_name=REPLICATION_LAG_ALARM_NAME,
            alarm_description=(
                f"A tenant's replication lag (Litestream upload to S3) has been above "
                f"{REPLICATION_LAG_THRESHOLD_SECONDS} s for {REPLICATION_LAG_MINUTES} minutes: "
                "a failover now would lose more than that. Which tenant: the Replication lag "
                "graph on the mtdb tenants dashboard (CL-14)."
            ),
            metric=replication_lag,
            threshold=REPLICATION_LAG_THRESHOLD_SECONDS,
            evaluation_periods=REPLICATION_LAG_MINUTES,
            datapoints_to_alarm=REPLICATION_LAG_MINUTES,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )

        # Every alarm in the stack, these and the CP-10 DLQ alarms, notifies the topic, on
        # ALARM and on OK (back to normal).
        action = cw_actions.SnsAction(self.topic)
        self.alarms = [node for node in stack.node.find_all() if isinstance(node, cw.Alarm)]
        for alarm in self.alarms:
            alarm.add_alarm_action(action)
            alarm.add_ok_action(action)

        # ---- dashboard -------------------------------------------------------------------
        self.dashboard = self._dashboard(
            functions=functions,
            state_machines=state_machines,
            unowned=unowned,
            replication_lag=replication_lag,
            work_queues=work_queues,
        )

        ssm.StringParameter(
            self,
            "AlarmTopicArnParameter",
            parameter_name=ALARM_TOPIC_ARN_PARAMETER,
            string_value=self.topic.topic_arn,
            description="CP-13 control-plane alarm topic ARN (subscribe to get alarms)",
        )
        CfnOutput(self, "AlarmTopicArn", value=self.topic.topic_arn)
        CfnOutput(
            self,
            "DashboardUrl",
            value=(
                f"https://{stack.region}.console.aws.amazon.com/cloudwatch/home?"
                f"region={stack.region}#dashboards:name={DASHBOARD_NAME}"
            ),
        )

    def _dashboard(
        self,
        *,
        functions: list[tuple[str, _lambda.Function]],
        state_machines: list[tuple[str, sfn.StateMachine]],
        unowned: cw.Metric,
        replication_lag: cw.MathExpression,
        work_queues: list[WorkQueue],
    ) -> cw.Dashboard:
        period = Duration.minutes(5)

        def short(name: str) -> str:
            return name.removeprefix(NAME_PREFIX)

        def graph(title: str, metrics: list[cw.IMetric], width: int = 12) -> cw.GraphWidget:
            return cw.GraphWidget(
                title=title,
                left=metrics,
                left_y_axis=cw.YAxisProps(min=0, show_units=False),
                width=width,
                height=6,
            )

        def per_workflow(metric: str, statistic: str = "Sum") -> list[cw.IMetric]:
            return [
                sm.metric(metric, period=period, statistic=statistic, label=short(name))
                for name, sm in state_machines
            ]

        dashboard = cw.Dashboard(
            self,
            "Dashboard",
            dashboard_name=DASHBOARD_NAME,
            default_interval=Duration.hours(3),
        )
        dashboard.add_widgets(
            cw.TextWidget(
                markdown=(
                    "### mtdb control plane (CP-13)\n"
                    "Workflows, controller Lambdas, tenant ownership and work queues. "
                    "Traces: X-Ray > Trace Map. Per-tenant worker metrics: the "
                    "`WorkerClusterStack-tenants` dashboard (CL-14). Alarms notify SNS "
                    f"`{ALARM_TOPIC_NAME}`."
                ),
                width=24,
                height=2,
            )
        )
        dashboard.add_widgets(
            cw.AlarmStatusWidget(
                title="Alarms",
                alarms=list(self.alarms),
                width=24,
                height=4,
                sort_by=cw.AlarmStatusWidgetSortBy.STATE_UPDATED_TIMESTAMP,
            )
        )
        dashboard.add_widgets(
            graph("Workflow runs started", per_workflow("ExecutionsStarted")),
            graph(
                "Workflow runs failed + timed out",
                [
                    cw.MathExpression(
                        expression=f"FILL(f{i}, 0) + FILL(t{i}, 0)",
                        using_metrics={
                            f"f{i}": sm.metric_failed(period=period),
                            f"t{i}": sm.metric_timed_out(period=period),
                        },
                        label=short(name),
                        period=period,
                    )
                    for i, (name, sm) in enumerate(state_machines)
                ],
            ),
        )
        dashboard.add_widgets(
            graph(
                "Workflow run time p95 (ms)",
                per_workflow("ExecutionTime", statistic="p95"),
            ),
            graph(
                "Lambda errors",
                [fn.metric_errors(period=period, label=short(n)) for n, fn in functions],
            ),
        )
        dashboard.add_widgets(
            graph(
                "Lambda throttles",
                [fn.metric_throttles(period=period, label=short(n)) for n, fn in functions],
            ),
            graph(
                "Lambda duration p95 (ms)",
                [
                    fn.metric_duration(period=period, statistic="p95", label=short(n))
                    for n, fn in functions
                ],
            ),
        )
        dashboard.add_widgets(
            graph("Tenants without a live owner", [unowned]),
            cw.GraphWidget(
                title="Worst tenant replication lag (s)",
                left=[replication_lag],
                left_y_axis=cw.YAxisProps(min=0, show_units=False),
                left_annotations=[
                    cw.HorizontalAnnotation(
                        value=REPLICATION_LAG_THRESHOLD_SECONDS, label="alarm"
                    )
                ],
                width=12,
                height=6,
            ),
        )
        dashboard.add_widgets(
            graph(
                "Work queue depth (visible messages)",
                [
                    wq.queue.metric_approximate_number_of_messages_visible(
                        period=period, statistic="Maximum", label=short(wq.spec.queue_name)
                    )
                    for wq in work_queues
                ],
            ),
            graph(
                "DLQ depth (any message is an alarm)",
                [
                    wq.dlq.metric_approximate_number_of_messages_visible(
                        period=period, statistic="Maximum", label=short(wq.spec.dlq_name)
                    )
                    for wq in work_queues
                ],
            ),
        )
        return dashboard
