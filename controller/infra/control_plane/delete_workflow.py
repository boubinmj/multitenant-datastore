"""CP-06: the delete workflow (`mtdb-dev-delete-tenant`), started by the tenant API.

Replaces the CP-04 placeholder. Input (set by CP-04, unchanged): {"tenant_id", "requested_at"}.
Execution names are `delete-<tenant>-<updated_at>` with `-r1`, `-r2`, ... for retries after a
failed run (lambdas/tenant_api/handler.py, `start_workflow`). The API has already written
DELETING and removed the tenant's usage plan and API key before it starts the run.

    LoadTenant ──► CheckTenant
                    ├─ no item ──────► TenantNotFound (Fail)
                    ├─ DELETED ──────► AlreadyDeleted (Succeed)
                    ├─ not DELETING ─► NotDeleting (Fail)
                    └─ DELETING
                         ▼
    ListWorkers ► ReleaseOnWorkers ► DeleteBackups ◄─┐ ► HasKey?
    (no worker: NoWorkers)            └─ not done ───┘     ├─ key ► ScheduleKeyDeletion ┐
                                                           └─ no key ───────────────────┤
                                                                                        ▼
                                                                 MarkDeleted ► Deleted (Succeed)

1. ListWorkers: the CP-07 assign Lambda (outside the VPC) lists the live owner and every running
   worker task. No running task (NoWorkerAvailable): nothing to release, carry on.
2. ReleaseOnWorkers: `release_tenant` (inside the worker VPC) sends `DELETE /tenants/{id}` to each
   task, so the owner releases its lease and stops replicating, and stale files are removed.
   The worker endpoint is not built yet (docs/interfaces/delete-workflow.md has the contract).
   Fail closed: if the live owner can't confirm it dropped the tenant (no endpoint, unreachable
   after the retries), the run fails HERE, before any backup is deleted, and the tenant stays
   DELETING. So until the workers have the endpoint, deleting a placed tenant cannot finish.
3. DeleteBackups: `delete_backups` (outside the VPC) removes `tenants/{id}/` from the tenant
   bucket, looping while there is more than one call's worth.
4. ScheduleKeyDeletion: the per-tenant KMS key from CP-05 (7 days, the KMS minimum). The ARN stays
   on the row so an operator can still CancelKeyDeletion within the window. A key already pending
   deletion (a retried run) counts as done: checked with DescribeKey.
5. MarkDeleted: DELETING -> DELETED, conditional on the status.

The placement row is NOT deleted: epochs must never go back (placement-table.md). The worker's
release leaves `{"tenant_id", "epoch"}`, which is what a released tenant looks like.

Every step is safe to run again, so a failed run is recovered by the API's next DELETE (`-r1`).
Nothing is rolled back: deleting only moves forward, and the tenant stays DELETING until a run
gets to the end.
"""

from pathlib import Path

from aws_cdk import Annotations, ArnFormat, Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from control_plane.provision_workflow import (
    CONDITIONAL_CHECK_FAILED,
    KEY_DELETION_WINDOW_DAYS,
    WORKER_PORT,
    WORKER_SUBNET_ID_PARAMETER,
    WORKER_VPC_ID_PARAMETER,
)
from control_plane.tenants_table import DELETED, DELETING

LAMBDA_DIR = Path(__file__).resolve().parent.parent / "lambdas" / "delete"

RELEASE_FUNCTION_NAME = "mtdb-dev-delete-release-tenant"
DELETE_BACKUPS_FUNCTION_NAME = "mtdb-dev-delete-backups"

# Published by the worker cluster stack (worker-cluster/infra), read here at deploy time.
TENANT_BUCKET_NAME_PARAMETER = "/mtdb/dev/worker-cluster/tenant-bucket-name"
# storage_layout.TENANTS_PREFIX in the worker cluster.
TENANTS_PREFIX = "tenants/"

# The live owner lacking DELETE /tenants/{id} always fails the run (release_tenant.py). This flag
# is about the OTHER tasks, which hold no lease: off, one without the endpoint is logged and
# skipped (its stale file stays). Turn on once every worker has it, with the CDK context value
# `requireWorkerDelete=true` (cdk.json or `-c`), like the placement controller's switches.
REQUIRE_WORKER_DELETE = False
REQUIRE_WORKER_DELETE_CONTEXT = "requireWorkerDelete"
WORKER_TIMEOUT_SECONDS = 10


def _key(path: str = "$.tenant_id") -> dict:
    return {"tenant_id": tasks.DynamoAttributeValue.from_string(sfn.JsonPath.string_at(path))}


def _str(value: str) -> tasks.DynamoAttributeValue:
    return tasks.DynamoAttributeValue.from_string(value)


class DeleteSteps(Construct):
    """The two step Lambdas and the workflow definition (`self.definition`). ListWorkers invokes
    the placement controller's assign Lambda (CP-07), passed in as `assign_function`.

    The state machine itself stays in TenantApi under its CP-04 construct id, so a deploy updates
    the existing `mtdb-dev-delete-tenant` in place instead of replacing it.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        tenants_table: dynamodb.ITable,
        assign_function: _lambda.IFunction,
    ) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)

        # ---- Step Lambdas ----------------------------------------------------------------
        flag = self.node.try_get_context(REQUIRE_WORKER_DELETE_CONTEXT)
        require_worker_delete = (
            REQUIRE_WORKER_DELETE if flag is None else str(flag).lower() == "true"
        )
        code = _lambda.Code.from_asset(str(LAMBDA_DIR), exclude=["__pycache__", "*.pyc"])

        # release_tenant talks to the workers on :8080, so it runs in their VPC. It makes no AWS
        # calls, so its security group allows the worker port only.
        vpc = ec2.Vpc.from_vpc_attributes(
            self,
            "WorkerVpc",
            vpc_id=ssm.StringParameter.value_for_string_parameter(self, WORKER_VPC_ID_PARAMETER),
            availability_zones=stack.availability_zones[:1],
        )
        subnet = ec2.Subnet.from_subnet_id(
            self,
            "WorkerSubnet",
            ssm.StringParameter.value_for_string_parameter(self, WORKER_SUBNET_ID_PARAMETER),
        )
        Annotations.of(subnet).acknowledge_warning(
            "@aws-cdk/aws-ec2:noSubnetRouteTableId",
            "Only used to place the Lambda's network interface; routes are never read.",
        )
        self.release_security_group = ec2.SecurityGroup(
            self,
            "ReleaseTenantSg",
            vpc=vpc,
            description="CP-06 release_tenant Lambda: outbound to the worker API only",
            allow_all_outbound=False,
        )
        self.release_security_group.add_egress_rule(
            ec2.Peer.any_ipv4(), ec2.Port.tcp(WORKER_PORT), "Worker API (DELETE /tenants/{id})"
        )
        self.release_tenant = self._function(
            "ReleaseTenantFunction",
            RELEASE_FUNCTION_NAME,
            "release_tenant.lambda_handler",
            code,
            description="CP-06: ask every worker task to drop the tenant (lease, replication, file)",
            environment={
                "WORKER_TIMEOUT_SECONDS": str(WORKER_TIMEOUT_SECONDS),
                "REQUIRE_WORKER_DELETE": "true" if require_worker_delete else "false",
            },
            timeout=Duration.minutes(2),
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnets=[subnet]),
            security_groups=[self.release_security_group],
        )

        # delete_backups only calls S3, so it runs outside the VPC.
        bucket = s3.Bucket.from_bucket_name(
            self,
            "TenantBucket",
            ssm.StringParameter.value_for_string_parameter(self, TENANT_BUCKET_NAME_PARAMETER),
        )
        self.delete_backups = self._function(
            "DeleteBackupsFunction",
            DELETE_BACKUPS_FUNCTION_NAME,
            "delete_backups.lambda_handler",
            code,
            description="CP-06: delete the tenant's backups (tenants/{id}/ in the tenant bucket)",
            environment={"TENANT_BUCKET_NAME": bucket.bucket_name},
            timeout=Duration.minutes(5),
        )
        # Only the tenants/ prefix: never migrations/ or anything else in the bucket.
        self.delete_backups.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:ListBucket"],
                resources=[bucket.bucket_arn],
                conditions={"StringLike": {"s3:prefix": [f"{TENANTS_PREFIX}*"]}},
            )
        )
        self.delete_backups.add_to_role_policy(
            iam.PolicyStatement(
                actions=["s3:DeleteObject"],
                resources=[bucket.arn_for_objects(f"{TENANTS_PREFIX}*")],
            )
        )

        # ---- Definition ------------------------------------------------------------------
        load = tasks.DynamoGetItem(
            self,
            "LoadTenant",
            table=tenants_table,
            key=_key(),
            consistent_read=True,
            result_path="$.tenant",
        )
        failed = sfn.Fail(
            self,
            "DeleteFailed",
            error_path=sfn.JsonPath.string_at("$.error.Error"),
            cause_path=sfn.JsonPath.string_at("$.error.Cause"),
        )

        def fail_on_error(state: sfn.TaskStateBase) -> None:
            # The tenant stays DELETING; the API's next DELETE starts the next attempt.
            state.add_catch(failed, errors=["States.ALL"], result_path="$.error")

        # 1. Workers
        list_workers = tasks.LambdaInvoke(
            self,
            "ListWorkers",
            lambda_function=assign_function,
            payload=sfn.TaskInput.from_object({"tenant_id": sfn.JsonPath.string_at("$.tenant_id")}),
            result_selector={
                "candidates": sfn.JsonPath.list_at("$.Payload.candidates"),
                "current_owner": sfn.JsonPath.string_at("$.Payload.current_owner"),
            },
            result_path="$.workers",
        )
        no_workers = sfn.Pass(
            self,
            "NoWorkers",
            comment="No running worker task: no lease to release, no local file to remove",
            result=sfn.Result.from_object({"candidates": [], "current_owner": None}),
            result_path="$.workers",
        )
        list_workers.add_catch(no_workers, errors=["NoWorkerAvailable"], result_path="$.note")
        fail_on_error(list_workers)

        # 2. Drop the tenant on every worker
        release = tasks.LambdaInvoke(
            self,
            "ReleaseOnWorkers",
            lambda_function=self.release_tenant,
            payload=sfn.TaskInput.from_object(
                {
                    "tenant_id": sfn.JsonPath.string_at("$.tenant_id"),
                    "candidates": sfn.JsonPath.list_at("$.workers.candidates"),
                    "current_owner": sfn.JsonPath.string_at("$.workers.current_owner"),
                }
            ),
            result_selector={
                "released": sfn.JsonPath.list_at("$.Payload.released"),
                "unsupported": sfn.JsonPath.list_at("$.Payload.unsupported"),
                "skipped": sfn.JsonPath.list_at("$.Payload.skipped"),
            },
            result_path="$.release",
        )
        # The owner is restarting or busy: 5 s, 10 s, 20 s, 40 s. A dead owner's lease lapses
        # within 30 s, and the next ListWorkers no longer names it.
        release.add_retry(
            errors=["WorkerUnavailable"],
            interval=Duration.seconds(5),
            max_attempts=4,
            backoff_rate=2,
        )
        fail_on_error(release)

        # 3. Backups in S3
        delete_backups = tasks.LambdaInvoke(
            self,
            "DeleteBackups",
            lambda_function=self.delete_backups,
            payload=sfn.TaskInput.from_object({"tenant_id": sfn.JsonPath.string_at("$.tenant_id")}),
            result_selector={
                "deleted": sfn.JsonPath.number_at("$.Payload.deleted"),
                "done": sfn.JsonPath.string_at("$.Payload.done"),
            },
            result_path="$.backups",
        )
        delete_backups.add_retry(
            errors=["BackupDeleteFailed"],
            interval=Duration.seconds(5),
            max_attempts=3,
            backoff_rate=2,
        )
        fail_on_error(delete_backups)

        # 5. DELETED
        mark_deleted = tasks.DynamoUpdateItem(
            self,
            "MarkDeleted",
            table=tenants_table,
            key=_key(),
            update_expression="SET #s = :deleted, updated_at = :now",
            condition_expression="#s = :deleting",
            expression_attribute_names={"#s": "status"},
            expression_attribute_values={
                ":deleted": _str(DELETED),
                ":deleting": _str(DELETING),
                ":now": _str(sfn.JsonPath.string_at("$$.State.EnteredTime")),
            },
            result_path=sfn.JsonPath.DISCARD,
        )
        # Status moved (another run finished first): decide again from the row.
        mark_deleted.add_catch(load, errors=[CONDITIONAL_CHECK_FAILED], result_path="$.error")
        fail_on_error(mark_deleted)
        mark_deleted.next(sfn.Succeed(self, "Deleted"))

        # 4. KMS key
        key_arn = sfn.JsonPath.string_at("$.tenant.Item.kms_key_arn.S")
        key_resources = [
            stack.format_arn(
                service="kms",
                resource="key",
                resource_name="*",
                arn_format=ArnFormat.SLASH_RESOURCE_NAME,
            )
        ]
        schedule_key_deletion = tasks.CallAwsService(
            self,
            "ScheduleKeyDeletion",
            service="kms",
            action="scheduleKeyDeletion",
            iam_action="kms:ScheduleKeyDeletion",
            iam_resources=key_resources,
            parameters={"KeyId": key_arn, "PendingWindowInDays": KEY_DELETION_WINDOW_DAYS},
            result_path=sfn.JsonPath.DISCARD,
        )
        # A retried run: the key may already be pending deletion, which KMS refuses to schedule
        # again. Check its state instead of matching the SDK error name.
        describe_key = tasks.CallAwsService(
            self,
            "DescribeKey",
            service="kms",
            action="describeKey",
            iam_action="kms:DescribeKey",
            iam_resources=key_resources,
            parameters={"KeyId": key_arn},
            result_selector={"state": sfn.JsonPath.string_at("$.KeyMetadata.KeyState")},
            result_path="$.key_check",
        )
        fail_on_error(describe_key)
        schedule_key_deletion.add_catch(describe_key, errors=["States.ALL"], result_path="$.error")
        schedule_key_deletion.next(mark_deleted)
        describe_key.next(
            sfn.Choice(self, "KeyPendingDeletion?")
            .when(
                sfn.Condition.string_equals("$.key_check.state", "PendingDeletion"),
                mark_deleted,
            )
            .otherwise(failed)
        )

        has_key = (
            sfn.Choice(self, "HasKey?")
            .when(sfn.Condition.is_present("$.tenant.Item.kms_key_arn.S"), schedule_key_deletion)
            .otherwise(mark_deleted)
        )
        backups_gone = (
            sfn.Choice(self, "BackupsGone?")
            .when(sfn.Condition.boolean_equals("$.backups.done", True), has_key)
            .otherwise(delete_backups)
        )

        list_workers.next(release)
        no_workers.next(release)
        release.next(delete_backups)
        delete_backups.next(backups_gone)

        status = "$.tenant.Item.status.S"
        check = (
            sfn.Choice(self, "CheckTenant")
            .when(
                sfn.Condition.is_not_present("$.tenant.Item"),
                sfn.Fail(
                    self,
                    "TenantNotFound",
                    error="TenantNotFound",
                    cause="No tenants row for this tenant_id",
                ),
            )
            .when(sfn.Condition.string_equals(status, DELETED), sfn.Succeed(self, "AlreadyDeleted"))
            .when(
                sfn.Condition.not_(sfn.Condition.string_equals(status, DELETING)),
                sfn.Fail(
                    self,
                    "NotDeleting",
                    error="TenantNotDeleting",
                    cause="The tenant is not DELETING; only the tenant API starts a delete",
                ),
            )
            .otherwise(list_workers)
        )
        self.definition: sfn.IChainable = load.next(check)

    def _function(
        self,
        construct_id: str,
        function_name: str,
        handler: str,
        code: _lambda.Code,
        *,
        description: str,
        environment: dict,
        timeout: Duration,
        **kwargs,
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
            timeout=timeout,
            tracing=_lambda.Tracing.ACTIVE,
            log_group=log_group,
            environment=environment,
            description=description,
            **kwargs,
        )
