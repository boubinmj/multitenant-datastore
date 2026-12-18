"""CP-10: the control plane's work queues, each with a dead-letter queue and a DLQ depth alarm.

    producer ──► mtdb-dev-migrations-q ──► migration worker (CL-11) ──► Step Functions callback
                       │ 5 failed receives
                       ▼
                 mtdb-dev-migrations-dlq ──► alarm mtdb-dev-migrations-dlq-depth (>= 1 message)

    producer ──► mtdb-dev-maintenance-q ──► maintenance worker (CL-12)
                       │ 5 failed receives
                       ▼
                 mtdb-dev-maintenance-dlq ──► alarm mtdb-dev-maintenance-dlq-depth (>= 1 message)

Producers: the canary migration state machine (CP-11) sends to migrations-q; maintenance
scheduling (CP-12) sends to maintenance-q. Consumers: the query tasks in the worker cluster
(CL-11, CL-12). CP-11 (migration_workflow.py) and CL-11 are built; CP-12 and CL-12 are not. This
construct only owns the queues, so each of those issues adds its own grant (`grant_send_messages` / `grant_consume_messages`).

A message a worker fails to process becomes visible again after the visibility timeout. After
`MAX_RECEIVE_COUNT` receives SQS moves it to the DLQ, where it stays for 14 days (the SQS
maximum), and the DLQ's alarm goes off. Once the cause is fixed, maintenance jobs can be moved
back in bulk (`aws sqs start-message-move-task`). Migration jobs must not be: they carry a Step
Functions task token that has usually expired by then, so they are retried through CP-11 with a
fresh token. Runbook in docs/interfaces/work-queues.md.

Names are fixed (like the tables) so the worker cluster stack can build the ARNs without a
cross-stack reference: the control plane already deploys after the worker cluster and reads
its SSM parameters, so the reverse direction must not depend on deploy order. The URLs and
ARNs are also published to SSM and as stack outputs.

The message bodies are an application contract, written down in
docs/interfaces/work-queues.md; the field names and job types below are its source of truth.
"""

from dataclasses import dataclass

from aws_cdk import CfnOutput, Duration, Stack
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_sqs as sqs
from aws_cdk import aws_ssm as ssm
from constructs import Construct

SSM_PREFIX = "/mtdb/dev/control-plane"

# A message moves to the DLQ on its sixth receive, i.e. after five failed attempts.
MAX_RECEIVE_COUNT = 5
# Workers long-poll: fewer empty receives, and new jobs are picked up within a second.
RECEIVE_WAIT = Duration.seconds(20)
# Queued work that nobody picked up in 4 days is stale (SQS default, kept explicit).
QUEUE_RETENTION = Duration.days(4)
# The SQS maximum: time to look at a failed message before it is gone.
DLQ_RETENTION = Duration.days(14)
# The DLQ alarm looks at this window; one message in it is enough to alarm.
ALARM_PERIOD = Duration.minutes(5)
DLQ_ALARM_THRESHOLD = 1


@dataclass(frozen=True)
class QueueSpec:
    key: str  # construct id prefix and SSM name part, e.g. "migrations"
    queue_name: str
    dlq_name: str
    # How long a received message stays hidden. A worker whose job runs longer must extend it
    # (ChangeMessageVisibility) or the message is delivered again while it still runs.
    visibility_timeout: Duration
    description: str

    @property
    def alarm_name(self) -> str:
        return f"{self.dlq_name}-depth"

    @property
    def url_parameter(self) -> str:
        return f"{SSM_PREFIX}/{self.key}-queue-url"

    @property
    def arn_parameter(self) -> str:
        return f"{SSM_PREFIX}/{self.key}-queue-arn"


MIGRATIONS = QueueSpec(
    key="migrations",
    queue_name="mtdb-dev-migrations-q",
    dlq_name="mtdb-dev-migrations-dlq",
    # One up.sql in one transaction on one tenant's SQLite file: seconds, not minutes.
    visibility_timeout=Duration.minutes(5),
    description="CP-11 -> CL-11: apply migrations/v{n}/up.sql to one tenant",
)
MAINTENANCE = QueueSpec(
    key="maintenance",
    queue_name="mtdb-dev-maintenance-q",
    dlq_name="mtdb-dev-maintenance-dlq",
    # VACUUM rewrites the whole file and snapshot compaction rewrites a generation: give them
    # longer than a migration.
    visibility_timeout=Duration.minutes(15),
    description="CP-12 -> CL-12: VACUUM, integrity_check or snapshot compaction on one tenant",
)

QUEUES = (MIGRATIONS, MAINTENANCE)

# ---- Message contract (docs/interfaces/work-queues.md) ----------------------------------

MIGRATION_FIELDS: dict[str, bool] = {  # field -> required
    "tenant_id": True,
    "version": True,  # n: apply migrations/v{n}/up.sql, schema_ver n-1 -> n
    "sql_key": True,  # S3 key of up.sql, e.g. migrations/v3/up.sql
    "task_token": False,  # Step Functions callback token (CP-11 waits on it)
    "requested_at": True,
}

MAINTENANCE_JOBS = ("vacuum", "integrity_check", "snapshot_compaction")
MAINTENANCE_FIELDS: dict[str, bool] = {
    "tenant_id": True,
    "job": True,  # one of MAINTENANCE_JOBS
    "requested_at": True,
}


class WorkQueue(Construct):
    """One work queue, its DLQ, the DLQ depth alarm, SSM parameters and outputs."""

    def __init__(self, scope: Construct, construct_id: str, *, spec: QueueSpec) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)
        self.spec = spec

        # Only this queue may use the DLQ as its dead-letter target. The source ARN is built
        # from the fixed name, since a token would make the two queues refer to each other.
        source_arn = stack.format_arn(service="sqs", resource=spec.queue_name)
        self.dlq = sqs.Queue(
            self,
            "Dlq",
            queue_name=spec.dlq_name,
            retention_period=DLQ_RETENTION,
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            enforce_ssl=True,
            redrive_allow_policy=sqs.RedriveAllowPolicy(
                redrive_permission=sqs.RedrivePermission.BY_QUEUE,
                source_queues=[sqs.Queue.from_queue_arn(self, "SourceRef", source_arn)],
            ),
        )

        self.queue = sqs.Queue(
            self,
            "Queue",
            queue_name=spec.queue_name,
            visibility_timeout=spec.visibility_timeout,
            retention_period=QUEUE_RETENTION,
            receive_message_wait_time=RECEIVE_WAIT,
            # SSE-SQS, not a KMS key: no key policy to keep in step with producers, and
            # EventBridge (CP-12) can deliver to it.
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            enforce_ssl=True,
            dead_letter_queue=sqs.DeadLetterQueue(
                queue=self.dlq, max_receive_count=MAX_RECEIVE_COUNT
            ),
        )

        self.alarm = cloudwatch.Alarm(
            self,
            "DlqDepthAlarm",
            alarm_name=spec.alarm_name,
            alarm_description=(
                f"{spec.queue_name}: a message failed {MAX_RECEIVE_COUNT} times and is in "
                f"{spec.dlq_name}. Follow the runbook in docs/interfaces/work-queues.md "
                "(migrations: never bulk redrive)."
            ),
            metric=self.dlq.metric_approximate_number_of_messages_visible(
                period=ALARM_PERIOD, statistic="Maximum"
            ),
            threshold=DLQ_ALARM_THRESHOLD,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            # An idle queue publishes no datapoints: that is an empty DLQ, not a problem.
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )

        ssm.StringParameter(
            self,
            "UrlParameter",
            parameter_name=spec.url_parameter,
            string_value=self.queue.queue_url,
            description=f"CP-10 {spec.queue_name} URL ({spec.description})",
        )
        ssm.StringParameter(
            self,
            "ArnParameter",
            parameter_name=spec.arn_parameter,
            string_value=self.queue.queue_arn,
            description=f"CP-10 {spec.queue_name} ARN ({spec.description})",
        )

        CfnOutput(self, "QueueUrl", value=self.queue.queue_url)
        CfnOutput(self, "QueueArn", value=self.queue.queue_arn)
        CfnOutput(self, "DlqUrl", value=self.dlq.queue_url)
        CfnOutput(self, "DlqArn", value=self.dlq.queue_arn)


class WorkQueues(Construct):
    """CP-10: migrations-q and maintenance-q, each with a DLQ, redrive policy and alarm."""

    def __init__(self, scope: Construct, construct_id: str) -> None:
        super().__init__(scope, construct_id)
        self.migrations = WorkQueue(self, "Migrations", spec=MIGRATIONS)
        self.maintenance = WorkQueue(self, "Maintenance", spec=MAINTENANCE)
