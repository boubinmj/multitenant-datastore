"""CL-13: nightly backup check. A scheduled ECS task restores a sample of tenants from S3 and
runs PRAGMA integrity_check (service/app/verify_backups.py).

    EventBridge rule (07:00 UTC) --RunTask--> Fargate task, worker image, private subnet

Same image and subnet as the workers, so the VPC needs nothing new: S3 through the gateway
endpoint, image pulls and logs through the existing interface endpoints, and KMS reached by
S3 on the task's behalf. Read-only: it never writes to the bucket or the tables.

Results are CloudWatch metrics (namespace mtdb/backups) written as Embedded Metric Format log
lines, so no CloudWatch monitoring endpoint is needed. An alarm goes off on any failure.
"""

from aws_cdk import Duration, RemovalPolicy, Stack
from aws_cdk import aws_cloudwatch as cloudwatch
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from constructs import Construct

from worker_cluster.compute import tenant_backup_keys_statement
from worker_cluster.network import WorkerNetwork
from worker_cluster.storage_layout import TENANTS_PREFIX

METRIC_NAMESPACE = "mtdb/backups"
SCHEDULE_HOUR_UTC = "7"  # 02:00 US Eastern (standard time)
SAMPLE_SIZE = "5"


class BackupVerifier(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        network: WorkerNetwork,
        cluster: ecs.ICluster,
        image: ecs.ContainerImage,
        bucket: s3.IBucket,
    ) -> None:
        super().__init__(scope, construct_id)
        stack = Stack.of(self)

        task_role = iam.Role(
            self, "TaskRole", assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com")
        )
        task_role.add_to_policy(
            iam.PolicyStatement(
                sid="ReadTenantBackups",
                actions=["s3:GetObject"],
                resources=[bucket.arn_for_objects(f"{TENANTS_PREFIX}*")],
            )
        )
        task_role.add_to_policy(
            iam.PolicyStatement(
                sid="ListTenantBackups",
                actions=["s3:ListBucket"],
                resources=[bucket.bucket_arn],
                conditions={"StringLike": {"s3:prefix": [TENANTS_PREFIX, f"{TENANTS_PREFIX}*"]}},
            )
        )
        task_role.add_to_policy(
            iam.PolicyStatement(
                sid="BucketLocation",
                actions=["s3:GetBucketLocation"],
                resources=[bucket.bucket_arn],
            )
        )
        task_role.add_to_policy(tenant_backup_keys_statement(stack, ["kms:Decrypt"]))

        # Room to restore a 100 MiB tenant (MAX_DB_BYTES) plus Litestream.
        self.task_definition = ecs.FargateTaskDefinition(
            self, "TaskDef", cpu=256, memory_limit_mib=1024, task_role=task_role
        )
        log_group = logs.LogGroup(
            self,
            "Logs",
            retention=logs.RetentionDays.ONE_MONTH,
            removal_policy=RemovalPolicy.DESTROY,
        )
        self.task_definition.add_container(
            "Verifier",
            image=image,
            command=["python", "-m", "app.verify_backups"],
            environment={
                "TENANT_BUCKET_NAME": bucket.bucket_name,
                "TENANT_BUCKET_REGION": bucket.env.region,
                "VERIFY_SAMPLE_SIZE": SAMPLE_SIZE,
                # Comma-separated tenants always checked, e.g. a canary. Empty = none.
                "VERIFY_ALWAYS": "",
            },
            logging=ecs.LogDrivers.aws_logs(stream_prefix="verify", log_group=log_group),
        )

        # Outbound only (to the VPC endpoints); nothing connects to it.
        self.security_group = ec2.SecurityGroup(self, "Sg", vpc=network.vpc)

        events.Rule(
            self,
            "Nightly",
            description="CL-13: restore a sample of tenant backups and run integrity_check",
            schedule=events.Schedule.cron(minute="0", hour=SCHEDULE_HOUR_UTC),
            targets=[
                targets.EcsTask(
                    cluster=cluster,
                    task_definition=self.task_definition,
                    subnet_selection=network.private_subnets,
                    security_groups=[self.security_group],
                    launch_type=ecs.LaunchType.FARGATE,
                )
            ],
        )

        self.alarm = cloudwatch.Alarm(
            self,
            "FailedAlarm",
            alarm_description="A nightly backup restore or integrity_check failed: see the verify logs",
            metric=cloudwatch.Metric(
                namespace=METRIC_NAMESPACE,
                metric_name="VerifyFailed",
                statistic="Sum",
                period=Duration.days(1),
            ),
            threshold=1,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
