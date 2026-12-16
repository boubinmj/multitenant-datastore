from aws_cdk import CfnOutput, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ssm as ssm
from constructs import Construct

from worker_cluster.backup_verifier import BackupVerifier
from worker_cluster.compute import WorkerService
from worker_cluster.dashboard import TenantDashboard
from worker_cluster.network import WorkerNetwork
from worker_cluster.router import LISTENER_PORT, TenantRouter
from worker_cluster.storage import TenantStorage

# Must match controller/infra/control_plane/{tenants_table,placement_table}.py.
TENANTS_TABLE_NAME = "mtdb-dev-tenants"
PLACEMENT_TABLE_NAME = "mtdb-dev-placement"

# Read by the control plane's provision and delete workflows (controller/infra/control_plane/
# provision_workflow.py WORKER_*_PARAMETER, delete_workflow.py TENANT_BUCKET_NAME_PARAMETER)
# at its deploy time.
SSM_PREFIX = "/mtdb/dev/worker-cluster"


class WorkerClusterStack(Stack):
    """Worker cluster: CL-01 network, CL-02 tenant storage, CL-03 workers, CL-08 router."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.network = WorkerNetwork(self, "Network")
        self.storage = TenantStorage(self, "Storage")

        # The control plane's tables (controller/infra: CP-02 tenants, CP-03 placement).
        # Imported by their fixed names, so there is no cross-stack reference. The control
        # plane stack owns them (RETAIN): this stack never creates or deletes them.
        placement_table = dynamodb.Table.from_table_name(
            self, "PlacementTable", PLACEMENT_TABLE_NAME
        )
        tenants_table = dynamodb.Table.from_table_name(self, "TenantsTable", TENANTS_TABLE_NAME)

        self.workers = WorkerService(
            self,
            "Workers",
            network=self.network,
            bucket=self.storage.bucket,
            placement_table=placement_table,
            tenants_table=tenants_table,
        )

        self.router = TenantRouter(
            self,
            "Router",
            network=self.network,
            cluster=self.workers.cluster,
            image=self.workers.image,
            placement_table=placement_table,
        )

        # CL-13: nightly restore + integrity_check of a sample of tenants.
        self.backup_verifier = BackupVerifier(
            self,
            "BackupVerifier",
            network=self.network,
            cluster=self.workers.cluster,
            image=self.workers.image,
            bucket=self.storage.bucket,
        )
        # CL-14: per-tenant metrics (EMF, from the worker and router logs) in one place.
        self.dashboard = TenantDashboard(self, "Observability")
        CfnOutput(
            self,
            "DashboardUrl",
            value=(
                f"https://{self.region}.console.aws.amazon.com/cloudwatch/home"
                f"?region={self.region}#dashboards/dashboard/"
                f"{self.dashboard.dashboard.dashboard_name}"
            ),
        )

        CfnOutput(
            self,
            "RunBackupVerifier",
            description="Run the nightly backup check now",
            value=(
                "aws ecs run-task --launch-type FARGATE"
                f" --cluster {self.workers.cluster.cluster_name}"
                f" --task-definition {self.backup_verifier.task_definition.task_definition_arn}"
                " --network-configuration 'awsvpcConfiguration={subnets=["
                f"{self.network.vpc.isolated_subnets[0].subnet_id}],securityGroups=["
                f"{self.backup_verifier.security_group.security_group_id}]}}'"
            ),
        )

        # Paste this output into edge/infra/cdk.json as context "dataPlane" (ID-05).
        CfnOutput(
            self,
            "EdgeDataPlaneContext",
            description="Value for edge/infra/cdk.json context.dataPlane",
            value=self.to_json_string(
                {
                    "albDns": self.router.alb.load_balancer_dns_name,
                    "targetArn": self.router.listener.listener_arn,
                    "vpcId": self.network.vpc.vpc_id,
                    "subnetIds": [s.subnet_id for s in self.network.alb_subnets.subnets],
                    "albSecurityGroupId": self.router.alb_security_group.security_group_id,
                    "port": LISTENER_PORT,
                }
            ),
        )
        CfnOutput(self, "RouterAlbDns", value=self.router.alb.load_balancer_dns_name)

        CfnOutput(self, "VpcId", value=self.network.vpc.vpc_id)
        CfnOutput(
            self,
            "PrivateSubnetId",
            value=self.network.vpc.isolated_subnets[0].subnet_id,
        )
        CfnOutput(self, "TenantBucketName", value=self.storage.bucket.bucket_name)
        CfnOutput(self, "ClusterName", value=self.workers.cluster.cluster_name)
        CfnOutput(self, "ServiceName", value=self.workers.service.service_name)
        CfnOutput(self, "PlacementTableName", value=placement_table.table_name)
        CfnOutput(self, "TenantsTableName", value=tenants_table.table_name)

        # For the control plane stack: deploy this stack first, then the control plane.
        for construct_id, name, value in (
            ("VpcIdParam", "vpc-id", self.network.vpc.vpc_id),
            (
                "PrivateSubnetIdParam",
                "private-subnet-id",
                self.network.vpc.isolated_subnets[0].subnet_id,
            ),
            ("ClusterNameParam", "cluster-name", self.workers.cluster.cluster_name),
            ("ServiceNameParam", "service-name", self.workers.service.service_name),
            # CP-06 delete workflow: removes tenants/{id}/ when a tenant is deleted.
            ("TenantBucketNameParam", "tenant-bucket-name", self.storage.bucket.bucket_name),
        ):
            ssm.StringParameter(
                self, construct_id, parameter_name=f"{SSM_PREFIX}/{name}", string_value=value
            )
