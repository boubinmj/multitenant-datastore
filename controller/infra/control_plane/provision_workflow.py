"""CP-05: the provision workflow (`mtdb-dev-provision-tenant`), started by the tenant API.

Replaces the CP-04 placeholder. Input (set by CP-04, unchanged): {"tenant_id", "quota",
"created_at"}. Execution names are `provision-<tenant>-<created_at>` with `-r1`, `-r2`, ...
for retries after a failed run (lambdas/tenant_api/handler.py, `start_workflow`).

    LoadTenant ──► CheckTenant
                    ├─ no item ───────────────► TenantNotFound (Fail)
                    ├─ ACTIVE ────────────────► AlreadyActive (Succeed)
                    ├─ DELETING / other ──────► Superseded (Succeed; CP-06 owns cleanup)
                    ├─ kms_key_arn saved ─────► UseSavedKey ─┐
                    └─ PROVISIONING ──► CreateKey ► SaveKeyArn ┤
                                                               ▼
                    PickOwner ► CreateDb ► MarkActive ► Provisioned (Succeed)

1. Per-tenant KMS key (kms:CreateKey, tagged `mtdb:tenant_id`). Its ARN is written to the
   tenants row right away, conditional on PROVISIONING and no key yet, so a retried run reuses
   the saved key instead of making a second one, and CP-06 can always find the key to delete.
2. Assign an owner: `pick_owner` (outside the VPC) lists the worker tasks and ranks them, the
   live owner first, then least loaded. STAND-IN for the CP-07 placement controller.
3. `create_db` (inside the worker VPC) calls `POST /tenants/{id}` on the chosen task, which
   takes the lease and creates `{id}.db` (CL-06). An existing file (409 TENANT_EXISTS) counts
   as done only if the placement table shows that task holding a live lease.
4. PROVISIONING -> ACTIVE, conditional on the status and on the key ARN this run saved.

Every conditional write that fails sends the run back to LoadTenant, which decides again from
the row: that is how a concurrent DELETE (PROVISIONING -> DELETING) or a parallel attempt wins.

Rollback: any other failure after the key exists runs RemoveKeyArn (conditional on PROVISIONING
and this key) and ScheduleKeyDeletion (7 days), then fails the run. The tenant stays
PROVISIONING with no key, so the client's next create starts `-r1` from a clean row. If the
status moved on (DELETING), the key stays on the row for CP-06 to delete.
Not rolled back: a .db file and lease already on a worker. The worker has no endpoint to drop
them yet. While the lease is live, the next attempt reuses them (pick_owner puts the live owner
first; create_db accepts its 409 TENANT_EXISTS). Once the lease has lapsed, that task's file is
stale: create_db skips it and places the tenant on another task, or fails with NoLiveLease.

Cross-stack inputs come from SSM parameters the worker cluster stack publishes (resolved at
deploy time, so `cdk synth` needs no lookups): WORKER_*_PARAMETER below.
"""

from pathlib import Path

from aws_cdk import Annotations, ArnFormat, Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from control_plane.tenants_table import ACTIVE, PROVISIONING

LAMBDA_DIR = Path(__file__).resolve().parent.parent / "lambdas" / "provision"

PICK_OWNER_FUNCTION_NAME = "mtdb-dev-provision-pick-owner"
CREATE_DB_FUNCTION_NAME = "mtdb-dev-provision-create-db"

# Published by the worker cluster stack (worker-cluster/infra), read here at deploy time.
WORKER_VPC_ID_PARAMETER = "/mtdb/dev/worker-cluster/vpc-id"
WORKER_SUBNET_ID_PARAMETER = "/mtdb/dev/worker-cluster/private-subnet-id"
WORKER_CLUSTER_NAME_PARAMETER = "/mtdb/dev/worker-cluster/cluster-name"
WORKER_SERVICE_NAME_PARAMETER = "/mtdb/dev/worker-cluster/service-name"
WORKER_PORT = 8080

KMS_TENANT_TAG = "mtdb:tenant_id"
# Shortest wait KMS allows; the key can still be recovered with CancelKeyDeletion until then.
KEY_DELETION_WINDOW_DAYS = 7

CONDITIONAL_CHECK_FAILED = "DynamoDB.ConditionalCheckFailedException"


def _key(table_path: str = "$.tenant_id") -> dict:
    return {
        "tenant_id": tasks.DynamoAttributeValue.from_string(sfn.JsonPath.string_at(table_path))
    }


def _str(value: str) -> tasks.DynamoAttributeValue:
    return tasks.DynamoAttributeValue.from_string(value)


def _now() -> tasks.DynamoAttributeValue:
    return _str(sfn.JsonPath.string_at("$$.State.EnteredTime"))


def _key_arn() -> tasks.DynamoAttributeValue:
    return _str(sfn.JsonPath.string_at("$.key.arn"))


class ProvisionSteps(Construct):
    """The two step Lambdas and the workflow definition (`self.definition`).

    The state machine itself stays in TenantApi under its CP-04 construct id, so a deploy updates
    the existing `mtdb-dev-provision-tenant` in place instead of replacing it.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        tenants_table: dynamodb.ITable,
        placement_table: dynamodb.ITable,
    ) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)

        # ---- Step Lambdas ----------------------------------------------------------------
        code = _lambda.Code.from_asset(str(LAMBDA_DIR), exclude=["__pycache__", "*.pyc"])
        cluster_name = ssm.StringParameter.value_for_string_parameter(
            self, WORKER_CLUSTER_NAME_PARAMETER
        )
        service_name = ssm.StringParameter.value_for_string_parameter(
            self, WORKER_SERVICE_NAME_PARAMETER
        )

        self.pick_owner = self._function(
            "PickOwnerFunction",
            PICK_OWNER_FUNCTION_NAME,
            "pick_owner.lambda_handler",
            code,
            description="CP-05: rank worker tasks for a new tenant (stand-in for CP-07)",
            environment={
                "PLACEMENT_TABLE_NAME": placement_table.table_name,
                "WORKER_CLUSTER_NAME": cluster_name,
                "WORKER_SERVICE_NAME": service_name,
                "WORKER_PORT": str(WORKER_PORT),
            },
        )
        placement_table.grant_read_data(self.pick_owner)
        # ListTasks has no resource ARN; scope it to the worker cluster with a condition.
        cluster_arn = stack.format_arn(
            service="ecs", resource="cluster", resource_name=cluster_name
        )
        self.pick_owner.add_to_role_policy(
            iam.PolicyStatement(
                actions=["ecs:ListTasks"],
                resources=["*"],
                conditions={"ArnEquals": {"ecs:cluster": cluster_arn}},
            )
        )
        self.pick_owner.add_to_role_policy(
            iam.PolicyStatement(
                actions=["ecs:DescribeTasks"],
                resources=[
                    stack.format_arn(
                        service="ecs",
                        resource="task",
                        resource_name=f"{cluster_name}/*",
                        arn_format=ArnFormat.SLASH_RESOURCE_NAME,
                    )
                ],
            )
        )

        # create_db talks to the workers on :8080, so it runs in their VPC (private subnet,
        # no internet). The worker security group already admits the whole VPC CIDR. It also
        # reads the placement table (HTTPS through the VPC's DynamoDB gateway endpoint).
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
        self.create_db_security_group = ec2.SecurityGroup(
            self,
            "CreateDbSg",
            vpc=vpc,
            description="CP-05 create_db Lambda: outbound to the worker API and DynamoDB only",
            allow_all_outbound=False,
        )
        self.create_db_security_group.add_egress_rule(
            ec2.Peer.any_ipv4(), ec2.Port.tcp(WORKER_PORT), "Worker API (CL-03)"
        )
        # The subnet has no internet route, so 443 only reaches the gateway endpoints.
        self.create_db_security_group.add_egress_rule(
            ec2.Peer.any_ipv4(), ec2.Port.tcp(443), "DynamoDB gateway endpoint (placement read)"
        )
        self.create_db = self._function(
            "CreateDbFunction",
            CREATE_DB_FUNCTION_NAME,
            "create_db.lambda_handler",
            code,
            description="CP-05: ask the chosen worker task to take the tenant and create its .db",
            environment={
                "PLACEMENT_TABLE_NAME": placement_table.table_name,
                "WORKER_TIMEOUT_SECONDS": "5",
            },
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnets=[subnet]),
            security_groups=[self.create_db_security_group],
        )
        # A 409 TENANT_EXISTS only counts if the placement table shows that task's live lease.
        placement_table.grant_read_data(self.create_db)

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
            "ProvisionFailed",
            error_path=sfn.JsonPath.string_at("$.error.Error"),
            cause_path=sfn.JsonPath.string_at("$.error.Cause"),
        )

        # Rollback: forget the key on the row, then schedule its deletion.
        schedule_key_deletion = self._schedule_key_deletion("ScheduleKeyDeletion")
        schedule_key_deletion.add_catch(
            failed, errors=["States.ALL"], result_path="$.rollback_error"
        )
        schedule_key_deletion.next(failed)
        remove_key_arn = tasks.DynamoUpdateItem(
            self,
            "RemoveKeyArn",
            table=tenants_table,
            key=_key(),
            update_expression="REMOVE kms_key_arn SET updated_at = :now",
            condition_expression="#s = :prov AND kms_key_arn = :arn",
            expression_attribute_names={"#s": "status"},
            expression_attribute_values={
                ":prov": _str(PROVISIONING),
                ":arn": _key_arn(),
                ":now": _now(),
            },
            result_path=sfn.JsonPath.DISCARD,
        )
        # Status moved on (CP-06 deletes the key it finds on the row) or a write failed (the
        # next attempt reuses the saved key): either way, keep the key and just fail.
        remove_key_arn.add_catch(failed, errors=["States.ALL"], result_path="$.rollback_error")
        remove_key_arn.next(schedule_key_deletion)

        def rollback_on_failure(state: sfn.TaskStateBase) -> None:
            state.add_catch(remove_key_arn, errors=["States.ALL"], result_path="$.error")

        # 1. Key
        create_key = tasks.CallAwsService(
            self,
            "CreateKey",
            service="kms",
            action="createKey",
            iam_action="kms:CreateKey",
            iam_resources=["*"],  # CreateKey has no resource ARN
            additional_iam_statements=[
                iam.PolicyStatement(actions=["kms:TagResource"], resources=["*"])
            ],
            parameters={
                "Description": sfn.JsonPath.format(
                    "mtdb tenant {} (CP-05)", sfn.JsonPath.string_at("$.tenant_id")
                ),
                "KeySpec": "SYMMETRIC_DEFAULT",
                "KeyUsage": "ENCRYPT_DECRYPT",
                "Tags": [
                    {"TagKey": KMS_TENANT_TAG,
                     "TagValue": sfn.JsonPath.string_at("$.tenant_id")},
                    {"TagKey": "mtdb:provision_execution",
                     "TagValue": sfn.JsonPath.string_at("$$.Execution.Name")},
                ],
            },
            result_selector={"arn": sfn.JsonPath.string_at("$.KeyMetadata.Arn")},
            result_path="$.key",
        )
        # Nothing exists yet, so nothing to undo.
        create_key.add_catch(failed, errors=["States.ALL"], result_path="$.error")

        save_key_arn = tasks.DynamoUpdateItem(
            self,
            "SaveKeyArn",
            table=tenants_table,
            key=_key(),
            update_expression="SET kms_key_arn = :arn, updated_at = :now",
            condition_expression="#s = :prov AND attribute_not_exists(kms_key_arn)",
            expression_attribute_names={"#s": "status"},
            expression_attribute_values={
                ":prov": _str(PROVISIONING),
                ":arn": _key_arn(),
                ":now": _now(),
            },
            result_path=sfn.JsonPath.DISCARD,
        )
        # Lost the race (another attempt saved a key, or a DELETE came in): our key is unused.
        discard_unused_key = self._schedule_key_deletion("DiscardUnusedKey")
        discard_unused_key.add_catch(load, errors=["States.ALL"], result_path="$.rollback_error")
        discard_unused_key.next(load)
        save_key_arn.add_catch(
            discard_unused_key, errors=[CONDITIONAL_CHECK_FAILED], result_path="$.error"
        )
        # Any other write failure: the key isn't on the row, so delete it directly.
        save_key_arn.add_catch(
            schedule_key_deletion, errors=["States.ALL"], result_path="$.error"
        )

        use_saved_key = sfn.Pass(
            self,
            "UseSavedKey",
            parameters={"arn": sfn.JsonPath.string_at("$.tenant.Item.kms_key_arn.S")},
            result_path="$.key",
        )

        # 2. Owner
        pick_owner = tasks.LambdaInvoke(
            self,
            "PickOwner",
            lambda_function=self.pick_owner,
            payload=sfn.TaskInput.from_object({"tenant_id": sfn.JsonPath.string_at("$.tenant_id")}),
            result_selector={"candidates": sfn.JsonPath.list_at("$.Payload.candidates")},
            result_path="$.placement",
        )
        # No task running yet (a deploy restarts the single worker): wait ~1.5 minutes.
        pick_owner.add_retry(
            errors=["NoWorkerAvailable"],
            interval=Duration.seconds(10),
            max_attempts=4,
            backoff_rate=1.5,
        )
        rollback_on_failure(pick_owner)

        # 3. Database on the owner
        create_db = tasks.LambdaInvoke(
            self,
            "CreateDb",
            lambda_function=self.create_db,
            payload=sfn.TaskInput.from_object(
                {
                    "tenant_id": sfn.JsonPath.string_at("$.tenant_id"),
                    "candidates": sfn.JsonPath.list_at("$.placement.candidates"),
                }
            ),
            result_selector={
                "owner_addr": sfn.JsonPath.string_at("$.Payload.owner_addr"),
                "created": sfn.JsonPath.string_at("$.Payload.created"),
            },
            result_path="$.owner",
        )
        create_db.add_retry(
            errors=["WorkerUnavailable"],
            interval=Duration.seconds(5),
            max_attempts=3,
            backoff_rate=2,
        )
        rollback_on_failure(create_db)

        # 4. ACTIVE
        mark_active = tasks.DynamoUpdateItem(
            self,
            "MarkActive",
            table=tenants_table,
            key=_key(),
            update_expression="SET #s = :active, updated_at = :now",
            condition_expression="#s = :prov AND kms_key_arn = :arn",
            expression_attribute_names={"#s": "status"},
            expression_attribute_values={
                ":active": _str(ACTIVE),
                ":prov": _str(PROVISIONING),
                ":arn": _key_arn(),
                ":now": _now(),
            },
            result_path=sfn.JsonPath.DISCARD,
        )
        mark_active.add_catch(load, errors=[CONDITIONAL_CHECK_FAILED], result_path="$.error")
        rollback_on_failure(mark_active)

        assign = pick_owner.next(create_db).next(mark_active).next(
            sfn.Succeed(self, "Provisioned")
        )
        use_saved_key.next(assign)
        create_key.next(save_key_arn)
        save_key_arn.next(pick_owner)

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
            .when(sfn.Condition.string_equals(status, ACTIVE), sfn.Succeed(self, "AlreadyActive"))
            .when(
                sfn.Condition.not_(sfn.Condition.string_equals(status, PROVISIONING)),
                sfn.Succeed(
                    self, "Superseded", comment="Status moved on (DELETING): CP-06 cleans up"
                ),
            )
            .when(sfn.Condition.is_present("$.tenant.Item.kms_key_arn.S"), use_saved_key)
            .otherwise(create_key)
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
            timeout=Duration.seconds(30),
            tracing=_lambda.Tracing.ACTIVE,
            log_group=log_group,
            environment=environment,
            description=description,
            **kwargs,
        )

    def _schedule_key_deletion(self, construct_id: str) -> tasks.CallAwsService:
        stack = Stack.of(self)
        return tasks.CallAwsService(
            self,
            construct_id,
            service="kms",
            action="scheduleKeyDeletion",
            iam_action="kms:ScheduleKeyDeletion",
            iam_resources=[
                stack.format_arn(
                    service="kms",
                    resource="key",
                    resource_name="*",
                    arn_format=ArnFormat.SLASH_RESOURCE_NAME,
                )
            ],
            parameters={
                "KeyId": sfn.JsonPath.string_at("$.key.arn"),
                "PendingWindowInDays": KEY_DELETION_WINDOW_DAYS,
            },
            result_path=sfn.JsonPath.DISCARD,
        )
