"""CL-03: ECS Fargate service running the worker HTTP API."""

from pathlib import Path

from aws_cdk import ArnFormat, Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_ecr_assets as ecr_assets
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from constructs import Construct

from worker_cluster.network import WorkerNetwork
from worker_cluster.storage_layout import MIGRATIONS_PREFIX, TENANTS_PREFIX
from worker_cluster.tracing import XRAY_ENV, add_xray_daemon

SERVICE_DIR = Path(__file__).resolve().parents[2] / "service"
API_PORT = 8080
# CP-10's migrations queue. Its name is fixed, like the tables, so this stack builds the ARN
# and URL itself: the control plane deploys after this stack (work-queues.md).
MIGRATIONS_QUEUE_NAME = "mtdb-dev-migrations-q"
# Tag on every per-tenant KMS key. Must match KMS_TENANT_TAG in
# controller/infra/control_plane/provision_workflow.py.
KMS_TENANT_TAG = "mtdb:tenant_id"


def tenant_backup_keys_statement(stack: Stack, actions: list[str]) -> iam.PolicyStatement:
    """Use of the per-tenant KMS keys (tagged KMS_TENANT_TAG), only through S3 (SSE-KMS)."""
    return iam.PolicyStatement(
        sid="TenantBackupKeys",
        actions=actions,
        resources=[
            stack.format_arn(
                service="kms",
                resource="key",
                resource_name="*",
                arn_format=ArnFormat.SLASH_RESOURCE_NAME,
            )
        ],
        conditions={
            "Null": {f"aws:ResourceTag/{KMS_TENANT_TAG}": "false"},
            "StringEquals": {"kms:ViaService": f"s3.{stack.region}.amazonaws.com"},
        },
    )


class WorkerService(Construct):
    """One Fargate task in the private subnet serving the worker API on port 8080.

    Tenant .db files live on the task's ephemeral storage, so they are lost whenever
    the task is replaced (deploy, crash, scale-in) until snapshot/WAL upload to S3
    exists.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        network: WorkerNetwork,
        bucket: s3.IBucket,
        placement_table: dynamodb.ITable,
        tenants_table: dynamodb.ITable,
    ) -> None:
        super().__init__(scope, construct_id)

        vpc = network.vpc
        stack = Stack.of(self)

        self.cluster = ecs.Cluster(self, "Cluster", vpc=vpc)

        # Task role: what the worker code itself may do. S3 access scoped to the worker's
        # prefixes, plus the per-tenant KMS keys Litestream encrypts backups with (below).
        self.task_role = iam.Role(
            self,
            "TaskRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
        )
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="TenantDataReadWrite",
                actions=[
                    "s3:GetObject",
                    "s3:PutObject",
                    # Litestream's retention deletes compacted/old LTX files.
                    "s3:DeleteObject",
                    "s3:GetObjectTagging",
                    "s3:PutObjectTagging",
                ],
                resources=[bucket.arn_for_objects(f"{TENANTS_PREFIX}*")],
            )
        )
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="MigrationsReadOnly",
                actions=["s3:GetObject"],
                resources=[bucket.arn_for_objects(f"{MIGRATIONS_PREFIX}*")],
            )
        )
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="ListOwnPrefixes",
                actions=["s3:ListBucket"],
                resources=[bucket.bucket_arn],
                conditions={
                    "StringLike": {
                        "s3:prefix": [f"{TENANTS_PREFIX}*", f"{MIGRATIONS_PREFIX}*"]
                    }
                },
            )
        )

        # Litestream looks up the bucket's region (listed in its S3 permission guide).
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="BucketLocation",
                actions=["s3:GetBucketLocation"],
                resources=[bucket.bucket_arn],
            )
        )

        # Per-tenant backup keys. The control plane's provision workflow (CP-05) creates one
        # key per tenant, tagged mtdb:tenant_id, with the default key policy, so this IAM
        # grant is enough. S3 calls KMS on the worker's behalf for SSE-KMS (GenerateDataKey
        # on upload, Decrypt on download/restore), so no KMS VPC endpoint is needed, and
        # kms:ViaService keeps the worker from using the keys directly.
        # A LITESTREAM_DEFAULT_KMS_KEY_ID key would need the same tag (or its own grant).
        self.task_role.add_to_policy(
            tenant_backup_keys_statement(stack, ["kms:GenerateDataKey", "kms:Decrypt"])
        )

        # Lease reads and conditional writes only (service/app/placement.py). Reached
        # through the DynamoDB gateway endpoint from CL-01.
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="PlacementLeases",
                actions=["dynamodb:GetItem", "dynamodb:UpdateItem"],
                resources=[placement_table.table_arn],
            )
        )
        # Status reads for the ACTIVE guard. The control plane (CP-04/CP-05) creates tenant
        # rows and changes their status.
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="TenantStatus",
                actions=["dynamodb:GetItem"],
                resources=[tenants_table.table_arn],
            )
        )
        # CL-11: after a migration the worker copies the version to schema_ver (and stamps
        # updated_at). The condition limits UpdateItem to those attributes, so the worker
        # still can't change a tenant's status, quota or key.
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="TenantSchemaVersion",
                actions=["dynamodb:UpdateItem"],
                resources=[tenants_table.table_arn],
                conditions={
                    "ForAllValues:StringEquals": {
                        "dynamodb:Attributes": ["tenant_id", "schema_ver", "updated_at"]
                    },
                    "StringEqualsIfExists": {"dynamodb:ReturnValues": "NONE"},
                },
            )
        )

        # CL-11: consume migrations-q (CP-10), through the SQS endpoint (network.py).
        migrations_queue_arn = stack.format_arn(
            service="sqs",
            resource=MIGRATIONS_QUEUE_NAME,
            arn_format=ArnFormat.NO_RESOURCE_NAME,
        )
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="MigrationsQueue",
                actions=[
                    "sqs:ReceiveMessage",
                    "sqs:DeleteMessage",
                    "sqs:ChangeMessageVisibility",
                    "sqs:GetQueueAttributes",
                ],
                resources=[migrations_queue_arn],
            )
        )
        # CL-11: answer CP-11's .waitForTaskToken. These actions take no resource ARN (the
        # token names the execution), so "*" is the only choice; a call works only with a
        # live token from a message on the queue above.
        self.task_role.add_to_policy(
            iam.PolicyStatement(
                sid="MigrationCallbacks",
                actions=[
                    "states:SendTaskSuccess",
                    "states:SendTaskFailure",
                    "states:SendTaskHeartbeat",
                ],
                resources=["*"],
            )
        )

        task_definition = ecs.FargateTaskDefinition(
            self,
            "TaskDef",
            cpu=256,
            memory_limit_mib=512,
            task_role=self.task_role,
        )

        log_group = logs.LogGroup(
            self,
            "Logs",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # Built locally by `cdk deploy` (needs Docker) and pushed to the bootstrap ECR
        # repo; tasks pull it through the ECR endpoints. The router (CL-08) runs the same
        # image with a different command.
        self.image = ecs.ContainerImage.from_asset(
            str(SERVICE_DIR),
            platform=ecr_assets.Platform.LINUX_AMD64,
        )

        task_definition.add_container(
            "Worker",
            image=self.image,
            port_mappings=[ecs.PortMapping(container_port=API_PORT)],
            # Read by PlacementConfig.from_env() and TenantsConfig.from_env(). Add
            # PLACEMENT_*_ATTR / TENANTS_*_ATTR here if the real tables' attribute names
            # differ from the service defaults. Regions are each table's own, which is
            # correct even for a table imported by ARN.
            environment={
                "PLACEMENT_TABLE_NAME": placement_table.table_name,
                "PLACEMENT_TABLE_REGION": placement_table.env.region,
                "TENANTS_TABLE_NAME": tenants_table.table_name,
                "TENANTS_TABLE_REGION": tenants_table.env.region,
                # Litestream replicates each owned tenant to tenants/{id}/gen-{epoch}/ here.
                # Optional: LITESTREAM_DEFAULT_KMS_KEY_ID for tenants without their own key.
                "TENANT_BUCKET_NAME": bucket.bucket_name,
                "TENANT_BUCKET_REGION": bucket.env.region,
                # CL-11: every task consumes this queue (app/migrations.py).
                "MIGRATIONS_QUEUE_URL": (
                    f"https://sqs.{stack.region}.{stack.url_suffix}/{stack.account}/"
                    f"{MIGRATIONS_QUEUE_NAME}"
                ),
                # CL-14: send traces to the X-Ray daemon sidecar below.
                **XRAY_ENV,
            },
            # Time for the shutdown hook: Litestream's final sync (up to 30s) per tenant,
            # in parallel, then lease release. ECS sends SIGKILL after this.
            stop_timeout=Duration.seconds(60),
            logging=ecs.LogDrivers.aws_logs(stream_prefix="worker", log_group=log_group),
        )
        # CL-14 metrics need nothing here: they are EMF lines in the worker's own logs,
        # which CloudWatch turns into mtdb/worker metrics.
        add_xray_daemon(
            task_definition,
            task_role=self.task_role,
            log_group=log_group,
            stream_prefix="xray",
        )

        # Only reachable from inside the VPC: the router (CL-08), and the controller later.
        self.security_group = ec2.SecurityGroup(self, "ServiceSg", vpc=vpc)
        self.security_group.add_ingress_rule(
            ec2.Peer.ipv4(vpc.vpc_cidr_block),
            ec2.Port.tcp(API_PORT),
            "Worker API from inside the VPC",
        )

        self.service = ecs.FargateService(
            self,
            "Service",
            cluster=self.cluster,
            task_definition=task_definition,
            desired_count=1,
            # Stop the old task before starting the new one, so two tasks never
            # run at once. Means a short outage on each deploy.
            min_healthy_percent=0,
            max_healthy_percent=100,
            assign_public_ip=False,
            vpc_subnets=network.private_subnets,
            security_groups=[self.security_group],
        )
