"""CP-07: the placement controller. Assigns new tenants and rebalances owned ones.

Contract: docs/interfaces/placement-controller.md. Code: lambdas/placement/.

Assign: Lambda `mtdb-dev-placement-assign`, called by the provision workflow's PickOwner step
(CP-05). Live owner first, then running worker tasks least loaded first.

Rebalance: state machine `mtdb-dev-placement-rebalance`.

    PlanRebalance ──► HasMoves
                       ├─ skipped / dry run / no moves ─► NothingToMove (Succeed)
                       └─ moves ─► MoveEach (Map, one at a time) ─► Rebalanced

    MoveEach item: MoveTenant ─► MoveSettled?
                                  ├─ reconcile_more ─► WaitToReconcile ─► ReconcileMove ─┐
                                  │        ▲─────────────────────────────────────────────┘
                                  └─ otherwise ─► MoveDone

ReconcileMove is the same Lambda called with an `adopt_pending` output: a restore was still
running after the rollback window, so the outcome is not final yet.

PlanRebalance (outside the VPC: ECS, DynamoDB, Step Functions) picks at most a few ACTIVE
tenants from the busiest task for the idlest. MoveTenant (inside the worker VPC) runs the
drain handshake: drain on the source (it releases the lease, epoch stays e), adopt on the
target (it acquires, epoch e+1). The controller itself never writes the placement table: the
workers keep making every lease write (placement-table.md).

An EventBridge rule runs the workflow every REBALANCE_EVERY. It is created DISABLED until the
workers have the drain and adopt endpoints (CL-10, CL-06); set the CDK context value
`placementRebalanceEnabled=true` (cdk.json or `-c`) to turn it on. The workflow can always be
started by hand, and `{"dry_run": true}` shows the plan without moving anything.
"""

from pathlib import Path

from aws_cdk import Annotations, ArnFormat, Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

# The whole lambdas/ folder is the asset (the handlers import `placement.fleet` etc. as a
# package); the other Lambdas' folders are left out.
LAMBDAS_DIR = Path(__file__).resolve().parent.parent / "lambdas"
OTHER_LAMBDA_DIRS = ["tenant_api", "provision", "delete"]

ASSIGN_FUNCTION_NAME = "mtdb-dev-placement-assign"
PLAN_FUNCTION_NAME = "mtdb-dev-placement-plan-rebalance"
MOVE_FUNCTION_NAME = "mtdb-dev-placement-move-tenant"
REBALANCE_STATE_MACHINE_NAME = "mtdb-dev-placement-rebalance"
REBALANCE_ENABLED_CONTEXT = "placementRebalanceEnabled"
REBALANCE_EVERY = Duration.minutes(10)

# Published by the worker cluster stack (worker-cluster/infra), read here at deploy time.
# Same parameters as the provision workflow (provision_workflow.py).
WORKER_VPC_ID_PARAMETER = "/mtdb/dev/worker-cluster/vpc-id"
WORKER_SUBNET_ID_PARAMETER = "/mtdb/dev/worker-cluster/private-subnet-id"
WORKER_CLUSTER_NAME_PARAMETER = "/mtdb/dev/worker-cluster/cluster-name"
WORKER_SERVICE_NAME_PARAMETER = "/mtdb/dev/worker-cluster/service-name"
WORKER_PORT = 8080

# The source waits for its final WAL sync (Litestream's shutdown sync is up to 30 s); the
# target restores the database before it answers.
DRAIN_TIMEOUT_SECONDS = 60
ADOPT_TIMEOUT_SECONDS = 120
# After a failed or timed-out adopt on the target, keep asking the source to take the tenant
# back this long (the target may still be restoring and holding the lease), then ask the
# target once more for its final state.
ROLLBACK_WINDOW_SECONDS = 180
ROLLBACK_INTERVAL_SECONDS = 10
# An `adopt_pending` move (a restore still running after the rollback window) is checked again
# every RECONCILE_EVERY, at most RECONCILE_MAX_ATTEMPTS times (about 10 minutes).
RECONCILE_EVERY = Duration.seconds(30)
RECONCILE_MAX_ATTEMPTS = 20


class PlacementController(Construct):
    """The three placement Lambdas, the rebalance workflow and its schedule."""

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

        code = _lambda.Code.from_asset(
            str(LAMBDAS_DIR),
            exclude=["__pycache__", "*.pyc", *OTHER_LAMBDA_DIRS],
        )
        cluster_name = ssm.StringParameter.value_for_string_parameter(
            self, WORKER_CLUSTER_NAME_PARAMETER
        )
        service_name = ssm.StringParameter.value_for_string_parameter(
            self, WORKER_SERVICE_NAME_PARAMETER
        )
        fleet_env = {
            "PLACEMENT_TABLE_NAME": placement_table.table_name,
            "WORKER_CLUSTER_NAME": cluster_name,
            "WORKER_SERVICE_NAME": service_name,
            "WORKER_PORT": str(WORKER_PORT),
        }
        rebalance_arn = stack.format_arn(
            service="states",
            resource="stateMachine",
            resource_name=REBALANCE_STATE_MACHINE_NAME,
            arn_format=ArnFormat.COLON_RESOURCE_NAME,
        )

        # ---- Lambdas outside the VPC: they read ECS, which the worker VPC can't reach ------
        self.assign = self._function(
            "AssignFunction",
            ASSIGN_FUNCTION_NAME,
            "placement.assign.lambda_handler",
            code,
            description="CP-07: rank worker tasks for a new tenant (live owner, least loaded)",
            environment=fleet_env,
        )
        self.plan = self._function(
            "PlanFunction",
            PLAN_FUNCTION_NAME,
            "placement.plan_rebalance.lambda_handler",
            code,
            description="CP-07: choose tenants to move from the busiest worker task",
            environment={
                **fleet_env,
                "TENANTS_TABLE_NAME": tenants_table.table_name,
                "REBALANCE_STATE_MACHINE_ARN": rebalance_arn,
            },
        )
        for fn in (self.assign, self.plan):
            placement_table.grant_read_data(fn)
            self._allow_ecs_reads(fn, cluster_name)
        tenants_table.grant_read_data(self.plan)
        self.plan.add_to_role_policy(
            iam.PolicyStatement(actions=["states:ListExecutions"], resources=[rebalance_arn])
        )

        # ---- Lambda inside the VPC: it talks to the workers on :8080 -----------------------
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
        self.move_security_group = ec2.SecurityGroup(
            self,
            "MoveTenantSg",
            vpc=vpc,
            description="CP-07 move_tenant Lambda: outbound to the worker API only",
            allow_all_outbound=False,
        )
        self.move_security_group.add_egress_rule(
            ec2.Peer.any_ipv4(), ec2.Port.tcp(WORKER_PORT), "Worker API (drain, adopt)"
        )
        self.move = self._function(
            "MoveFunction",
            MOVE_FUNCTION_NAME,
            "placement.move_tenant.lambda_handler",
            code,
            description="CP-07: move one tenant with the drain handshake (drain, then adopt)",
            environment={
                "DRAIN_TIMEOUT_SECONDS": str(DRAIN_TIMEOUT_SECONDS),
                "ADOPT_TIMEOUT_SECONDS": str(ADOPT_TIMEOUT_SECONDS),
                "ROLLBACK_WINDOW_SECONDS": str(ROLLBACK_WINDOW_SECONDS),
                "ROLLBACK_INTERVAL_SECONDS": str(ROLLBACK_INTERVAL_SECONDS),
                "RECONCILE_MAX_ATTEMPTS": str(RECONCILE_MAX_ATTEMPTS),
            },
            # Worst case: drain, adopt on the target, the rollback window plus one last adopt
            # on the source, then one adopt on the target to learn its final state.
            timeout=Duration.seconds(
                DRAIN_TIMEOUT_SECONDS
                + ADOPT_TIMEOUT_SECONDS
                + ROLLBACK_WINDOW_SECONDS
                + 2 * ADOPT_TIMEOUT_SECONDS
                + 30
            ),
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnets=[subnet]),
            security_groups=[self.move_security_group],
        )

        # ---- Rebalance workflow --------------------------------------------------------------
        plan = tasks.LambdaInvoke(
            self,
            "PlanRebalance",
            lambda_function=self.plan,
            payload=sfn.TaskInput.from_object(
                {
                    "input": sfn.JsonPath.object_at("$"),
                    "execution_id": sfn.JsonPath.string_at("$$.Execution.Id"),
                }
            ),
            result_selector={
                "dry_run": sfn.JsonPath.string_at("$.Payload.dry_run"),
                "skipped": sfn.JsonPath.string_at("$.Payload.skipped"),
                "moves": sfn.JsonPath.list_at("$.Payload.moves"),
                "load": sfn.JsonPath.object_at("$.Payload.load"),
                "load_after": sfn.JsonPath.object_at("$.Payload.load_after"),
            },
            result_path="$.plan",
        )
        move = tasks.LambdaInvoke(
            self,
            "MoveTenant",
            lambda_function=self.move,
            payload=sfn.TaskInput.from_json_path_at("$"),
            output_path="$.Payload",
            # The default retries on Lambda service errors are safe: the drain is fenced by
            # from_epoch, so a repeat after a finished move gets WRONG_OWNER and does nothing.
        )
        reconcile = tasks.LambdaInvoke(
            self,
            "ReconcileMove",
            lambda_function=self.move,
            payload=sfn.TaskInput.from_json_path_at("$"),
            output_path="$.Payload",
            # Retries are safe too: reconcile only sends idempotent adopts.
        )
        settled = sfn.Choice(self, "MoveSettled")
        wait = sfn.Wait(self, "WaitToReconcile", time=sfn.WaitTime.duration(RECONCILE_EVERY))
        move.next(settled)
        wait.next(reconcile)
        reconcile.next(settled)
        settled.when(sfn.Condition.boolean_equals("$.reconcile_more", True), wait).otherwise(
            sfn.Pass(self, "MoveDone")
        )
        move_each = sfn.Map(
            self,
            "MoveEach",
            items_path="$.plan.moves",
            max_concurrency=1,  # one tenant unavailable at a time
            result_path="$.results",
        )
        move_each.item_processor(move)

        has_moves = (
            sfn.Choice(self, "HasMoves")
            .when(
                sfn.Condition.or_(
                    sfn.Condition.boolean_equals("$.plan.dry_run", True),
                    sfn.Condition.is_not_null("$.plan.skipped"),
                    sfn.Condition.is_not_present("$.plan.moves[0]"),
                ),
                sfn.Succeed(self, "NothingToMove"),
            )
            .otherwise(move_each.next(sfn.Succeed(self, "Rebalanced")))
        )

        self.rebalance_state_machine = sfn.StateMachine(
            self,
            "RebalanceWorkflow",
            state_machine_name=REBALANCE_STATE_MACHINE_NAME,
            comment="CP-07: move tenants from the busiest worker task (drain, then adopt)",
            definition_body=sfn.DefinitionBody.from_chainable(plan.next(has_moves)),
            timeout=Duration.hours(1),
            tracing_enabled=True,
        )

        enabled = str(self.node.try_get_context(REBALANCE_ENABLED_CONTEXT)).lower() == "true"
        self.schedule = events.Rule(
            self,
            "RebalanceSchedule",
            description="CP-07: start the placement rebalance workflow",
            schedule=events.Schedule.rate(REBALANCE_EVERY),
            enabled=enabled,
            targets=[
                targets.SfnStateMachine(
                    self.rebalance_state_machine,
                    input=events.RuleTargetInput.from_object({"dry_run": False}),
                )
            ],
        )

    def _allow_ecs_reads(self, fn: _lambda.Function, cluster_name: str) -> None:
        stack = Stack.of(self)
        # ListTasks has no resource ARN; scope it to the worker cluster with a condition.
        cluster_arn = stack.format_arn(
            service="ecs", resource="cluster", resource_name=cluster_name
        )
        fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["ecs:ListTasks"],
                resources=["*"],
                conditions={"ArnEquals": {"ecs:cluster": cluster_arn}},
            )
        )
        fn.add_to_role_policy(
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

    def _function(
        self,
        construct_id: str,
        function_name: str,
        handler: str,
        code: _lambda.Code,
        *,
        description: str,
        environment: dict,
        timeout: Duration = Duration.seconds(30),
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
