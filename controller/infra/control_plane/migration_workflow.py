"""CP-11: the canary migration workflow (`mtdb-dev-migrate-tenants`).

Rolls a schema migration (`up.sql`, version n) out to every tenant: canary tenants first, then
waves, halting when a wave has too many failures. An operator starts it (`make
controller-migrate`, controller/scripts/migrate.py); nothing starts it automatically.

    Plan ──► Waves (Map, one wave at a time)
              │
              ├─ Tenants (Map, the whole wave at once)
              │     SendMigration ── sqs:sendMessage.waitForTaskToken ──► mtdb-dev-migrations-q
              │       ├─ SendTaskSuccess {"tenant_id", "schema_ver"} ─► Migrated
              │       └─ SendTaskFailure / timeout (10 min) ──────────► NotMigrated
              ▼
             EvaluateWave ──► TooManyFailures? ── yes ─► FailureThresholdExceeded (Fail)
                                                 └ no ──► next wave
    ──► Done (Succeed): {"version", "sql_key", "skipped", "waves": [per-wave results]}

1. Plan (`mtdb-dev-migrate-plan`, lambdas/migrate/plan.py): uploads `sql` to
   `migrations/v{n}/up.sql` in the tenant bucket (or checks it is there, and refuses different
   SQL for a version that exists), picks the tenants at `schema_ver` n-1 (ACTIVE or SUSPENDED),
   and splits them into the canary wave and waves of `wave_size`.
2. One message per tenant on migrations-q (CP-10), carrying a task token. The owning worker
   (CL-11) applies up.sql and bumps the file's version in one transaction, copies it to
   `tenants.schema_ver`, and answers the token. Contract: docs/interfaces/work-queues.md.
   A message that never gets an answer (no live owner, the message went to the DLQ) times out
   after MIGRATION_TIMEOUT and counts as a failure.
3. EvaluateWave (`mtdb-dev-migrate-evaluate`, lambdas/migrate/evaluate.py) checks each tenant's
   `schema_ver` (writing it forward if the worker's copy was lost), and halts the rollout when
   more than `max_failures` tenants failed: any failure in the canary wave, or more than
   `failure_threshold_pct` percent of a later wave.

Halting stops new waves only. Tenants already migrated stay migrated (there is no down.sql):
fix the cause and start the workflow again with the same version, which skips the migrated
tenants (they are already at n), or only the failed ones with `tenants`.

Input: see lambdas/migrate/plan.py. Docs: docs/interfaces/migration-workflow.md.
"""

from pathlib import Path

from aws_cdk import CfnOutput, Duration, RemovalPolicy
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_sqs as sqs
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from control_plane.delete_workflow import TENANT_BUCKET_NAME_PARAMETER

LAMBDA_DIR = Path(__file__).resolve().parent.parent / "lambdas" / "migrate"

STATE_MACHINE_NAME = "mtdb-dev-migrate-tenants"
PLAN_FUNCTION_NAME = "mtdb-dev-migrate-plan"
EVALUATE_FUNCTION_NAME = "mtdb-dev-migrate-evaluate"

# storage_layout.MIGRATIONS_PREFIX in the worker cluster.
MIGRATIONS_PREFIX = "migrations/"
# How long one tenant's migration may take from send to callback. The worker gives up on a
# statement after 120 s; the rest covers queue pickup and a forward to the owner. A message that
# cannot be delivered (no live owner) is retried by SQS for longer than this, so the wait ends
# first and the tenant counts as failed instead of holding up the rollout.
MIGRATION_TIMEOUT = Duration.minutes(10)
# Plan caps wave_size at this (lambdas/migrate/plan.py MAX_WAVE_SIZE): a wave runs all at once.
WAVE_CONCURRENCY = 40
# A rollout over many waves of slow tenants still ends within a day.
WORKFLOW_TIMEOUT = Duration.hours(24)
FAILURE_THRESHOLD_ERROR = "FailureThresholdExceeded"


class MigrationWorkflow(Construct):
    """The two step Lambdas and the `mtdb-dev-migrate-tenants` state machine."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        tenants_table: dynamodb.ITable,
        migrations_queue: sqs.IQueue,
    ) -> None:
        super().__init__(scope, construct_id)

        bucket = s3.Bucket.from_bucket_name(
            self,
            "TenantBucket",
            ssm.StringParameter.value_for_string_parameter(self, TENANT_BUCKET_NAME_PARAMETER),
        )
        code = _lambda.Code.from_asset(str(LAMBDA_DIR), exclude=["__pycache__", "*.pyc"])

        # ---- Lambdas (outside the VPC: S3 and DynamoDB APIs only) ---------------------------
        self.plan = self._function(
            "PlanFunction",
            PLAN_FUNCTION_NAME,
            "plan.lambda_handler",
            code,
            description="CP-11: upload migrations/v{n}/up.sql and plan the canary and waves",
            environment={
                "TENANTS_TABLE_NAME": tenants_table.table_name,
                "TENANT_BUCKET_NAME": bucket.bucket_name,
            },
        )
        # Reads tenants (Query on ByStatus, GetItem for named tenants).
        tenants_table.grant_read_data(self.plan)
        # Only migrations/: never tenant data. ListBucket so a missing key reads as 404.
        self.plan.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject", "s3:PutObject"],
                resources=[bucket.arn_for_objects(f"{MIGRATIONS_PREFIX}*")],
            )
        )
        self.plan.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:ListBucket"],
                resources=[bucket.bucket_arn],
                conditions={"StringLike": {"s3:prefix": [f"{MIGRATIONS_PREFIX}*"]}},
            )
        )

        self.evaluate = self._function(
            "EvaluateFunction",
            EVALUATE_FUNCTION_NAME,
            "evaluate.lambda_handler",
            code,
            description="CP-11: count a wave's failures, confirm schema_ver, halt or go on",
            environment={"TENANTS_TABLE_NAME": tenants_table.table_name},
        )
        self.evaluate.add_to_role_policy(
            iam.PolicyStatement(
                actions=["dynamodb:GetItem", "dynamodb:UpdateItem"],
                resources=[tenants_table.table_arn],
            )
        )

        # ---- Definition ------------------------------------------------------------------
        plan = tasks.LambdaInvoke(
            self,
            "Plan",
            lambda_function=self.plan,
            payload=sfn.TaskInput.from_json_path_at("$"),
            result_selector={
                "version.$": "$.Payload.version",
                "sql_key.$": "$.Payload.sql_key",
                "uploaded.$": "$.Payload.uploaded",
                "tenant_count.$": "$.Payload.tenant_count",
                "waves.$": "$.Payload.waves",
                "skipped.$": "$.Payload.skipped",
            },
            # Replaces the input: the SQL text is in S3 now, no need to carry it along.
            result_path="$",
        )
        # A concurrent run is mid-way through uploading the same version: read it again shortly.
        plan.add_retry(
            errors=["UploadInProgress"],
            interval=Duration.seconds(2),
            max_attempts=3,
            backoff_rate=2,
        )

        # One tenant: send, wait for the worker's callback.
        send = tasks.SqsSendMessage(
            self,
            "SendMigration",
            queue=migrations_queue,
            integration_pattern=sfn.IntegrationPattern.WAIT_FOR_TASK_TOKEN,
            message_body=sfn.TaskInput.from_object(
                {
                    "tenant_id": sfn.JsonPath.string_at("$.tenant_id"),
                    "version": sfn.JsonPath.number_at("$.version"),
                    "sql_key": sfn.JsonPath.string_at("$.sql_key"),
                    "task_token": sfn.JsonPath.task_token,
                    "requested_at": sfn.JsonPath.string_at("$$.State.EnteredTime"),
                }
            ),
            task_timeout=sfn.Timeout.duration(MIGRATION_TIMEOUT),
            result_path="$.callback",
        )
        migrated = sfn.Pass(
            self,
            "Migrated",
            parameters={
                "tenant_id": sfn.JsonPath.string_at("$.tenant_id"),
                "ok": True,
                "schema_ver": sfn.JsonPath.number_at("$.callback.schema_ver"),
            },
        )
        not_migrated = sfn.Pass(
            self,
            "NotMigrated",
            parameters={
                "tenant_id": sfn.JsonPath.string_at("$.tenant_id"),
                "ok": False,
                "error": sfn.JsonPath.string_at("$.error.Error"),
                "cause": sfn.JsonPath.string_at("$.error.Cause"),
            },
        )
        # Every failure of one tenant (MigrationFailed, States.Timeout, a send error) becomes a
        # result: the wave decides, not the first tenant that fails.
        send.add_catch(not_migrated, errors=["States.ALL"], result_path="$.error")
        send.next(migrated)

        tenants = sfn.Map(
            self,
            "Tenants",
            items_path="$.wave.tenants",
            item_selector={
                "tenant_id": sfn.JsonPath.string_at("$$.Map.Item.Value"),
                "version": sfn.JsonPath.number_at("$.version"),
                "sql_key": sfn.JsonPath.string_at("$.sql_key"),
            },
            max_concurrency=WAVE_CONCURRENCY,
            result_path="$.results",
        )
        tenants.item_processor(send)

        evaluate = tasks.LambdaInvoke(
            self,
            "EvaluateWave",
            lambda_function=self.evaluate,
            payload=sfn.TaskInput.from_object(
                {
                    "version": sfn.JsonPath.number_at("$.version"),
                    "wave": sfn.JsonPath.object_at("$.wave"),
                    "results": sfn.JsonPath.list_at("$.results"),
                }
            ),
            result_selector={"evaluation.$": "$.Payload"},
            output_path="$.evaluation",
        )

        halt = sfn.Fail(
            self,
            "FailureThresholdExceeded",
            error=FAILURE_THRESHOLD_ERROR,
            cause_path=sfn.JsonPath.string_at("$.summary"),
        )
        wave_done = sfn.Pass(self, "WaveDone")
        check = (
            sfn.Choice(self, "TooManyFailures?")
            .when(sfn.Condition.boolean_equals("$.halt", True), halt)
            .otherwise(wave_done)
        )

        waves = sfn.Map(
            self,
            "Waves",
            items_path="$.waves",
            item_selector={
                "version": sfn.JsonPath.number_at("$.version"),
                "sql_key": sfn.JsonPath.string_at("$.sql_key"),
                "wave": sfn.JsonPath.object_at("$$.Map.Item.Value"),
            },
            # One wave at a time, in order: the canary wave is wave 0.
            max_concurrency=1,
            result_path="$.results",
        )
        waves.item_processor(tenants.next(evaluate).next(check))

        done = sfn.Pass(
            self,
            "Done",
            parameters={
                "version": sfn.JsonPath.number_at("$.version"),
                "sql_key": sfn.JsonPath.string_at("$.sql_key"),
                "uploaded.$": "$.uploaded",
                "tenant_count": sfn.JsonPath.number_at("$.tenant_count"),
                "skipped": sfn.JsonPath.list_at("$.skipped"),
                "waves": sfn.JsonPath.list_at("$.results"),
            },
        )

        self.state_machine = sfn.StateMachine(
            self,
            "StateMachine",
            state_machine_name=STATE_MACHINE_NAME,
            comment="CP-11: canary then waves of migrations/v{n}/up.sql; halts on failures",
            definition_body=sfn.DefinitionBody.from_chainable(
                plan.next(waves).next(done).next(sfn.Succeed(self, "RolloutComplete"))
            ),
            timeout=WORKFLOW_TIMEOUT,
            tracing_enabled=True,
        )

        CfnOutput(self, "StateMachineArn", value=self.state_machine.state_machine_arn)

    def _function(
        self,
        construct_id: str,
        function_name: str,
        handler: str,
        code: _lambda.Code,
        *,
        description: str,
        environment: dict,
    ) -> _lambda.Function:
        log_group = logs.LogGroup(
            self,
            f"{construct_id}Logs",
            log_group_name=f"/aws/lambda/{function_name}",
            retention=logs.RetentionDays.TWO_WEEKS,
            removal_policy=RemovalPolicy.DESTROY,
        )
        return _lambda.Function(
            self,
            construct_id,
            function_name=function_name,
            runtime=_lambda.Runtime.PYTHON_3_13,
            architecture=_lambda.Architecture.X86_64,
            handler=handler,
            code=code,
            memory_size=256,
            timeout=Duration.seconds(60),
            tracing=_lambda.Tracing.ACTIVE,
            log_group=log_group,
            environment=environment,
            description=description,
        )
