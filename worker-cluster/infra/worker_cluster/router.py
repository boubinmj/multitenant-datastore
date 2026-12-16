"""CL-08: tenant router behind an internal ALB, the target of the edge API's VPC link (ID-05).

    edge API --VPC link--> ALB :80 --/tenants/*/execute--> router :8080 --> owning worker :8080

The router (service/app/router.py) looks up each tenant's owner in the placement table and
forwards to that worker, retrying WRONG_OWNER itself. It runs the worker's image with a
different command, in the workers' subnet. The ALB spans that subnet plus the ALB-only one.

Nothing may reach the ALB yet. The edge stack adds its own ingress rule, from its VPC link's
security group to the ALB's, when it is deployed with this stack's EdgeDataPlaneContext.
"""

import json

from aws_cdk import Duration, RemovalPolicy
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_ecs as ecs
from aws_cdk import aws_elasticloadbalancingv2 as elbv2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_logs as logs
from constructs import Construct

from worker_cluster.network import WorkerNetwork
from worker_cluster.tracing import XRAY_ENV, add_xray_daemon

ROUTER_PORT = 8080
LISTENER_PORT = 80
EXECUTE_PATH_PATTERN = "/tenants/*/execute"

# Anything else that reaches the ALB. Same format as every other error clients see; an ALB
# fixed response can't include the request ID.
NOT_FOUND_BODY = json.dumps(
    {"error": {"code": "NOT_FOUND", "message": "Route not found", "request_id": None}}
)


class TenantRouter(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        network: WorkerNetwork,
        cluster: ecs.ICluster,
        image: ecs.ContainerImage,
        placement_table: dynamodb.ITable,
    ) -> None:
        super().__init__(scope, construct_id)

        vpc = network.vpc

        # Reads placement only. Never writes it and never touches S3 or the tenants table.
        task_role = iam.Role(
            self, "TaskRole", assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com")
        )
        task_role.add_to_policy(
            iam.PolicyStatement(
                sid="PlacementRead",
                actions=["dynamodb:GetItem"],
                resources=[placement_table.table_arn],
            )
        )

        task_definition = ecs.FargateTaskDefinition(
            self, "TaskDef", cpu=256, memory_limit_mib=512, task_role=task_role
        )
        log_group = logs.LogGroup(
            self,
            "Logs",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )
        task_definition.add_container(
            "Router",
            image=image,
            command=[
                "uvicorn", "app.router:app", "--host", "0.0.0.0", "--port", str(ROUTER_PORT),
            ],
            port_mappings=[ecs.PortMapping(container_port=ROUTER_PORT)],
            environment={
                "PLACEMENT_TABLE_NAME": placement_table.table_name,
                "PLACEMENT_TABLE_REGION": placement_table.env.region,
                **XRAY_ENV,
            },
            logging=ecs.LogDrivers.aws_logs(stream_prefix="router", log_group=log_group),
        )
        # CL-14: traces go to this sidecar; metrics are EMF lines in the router's logs.
        add_xray_daemon(
            task_definition, task_role=task_role, log_group=log_group, stream_prefix="xray"
        )

        # Outbound to workers (:8080), DynamoDB (gateway endpoint) and CloudWatch Logs.
        # Inbound only from the ALB: add_targets below opens that.
        self.security_group = ec2.SecurityGroup(
            self, "RouterSg", vpc=vpc, description="Tenant router (CL-08)"
        )
        self.service = ecs.FargateService(
            self,
            "Service",
            cluster=cluster,
            task_definition=task_definition,
            desired_count=1,
            # Stateless, so unlike the workers it can start the new task before stopping
            # the old one: deploys without an outage.
            min_healthy_percent=100,
            max_healthy_percent=200,
            assign_public_ip=False,
            vpc_subnets=network.private_subnets,
            security_groups=[self.security_group],
        )

        self.alb_security_group = ec2.SecurityGroup(
            self,
            "AlbSg",
            vpc=vpc,
            description="Tenant router ALB (CL-08); the edge VPC link adds its own ingress",
            allow_all_outbound=False,  # add_targets allows outbound to the router only
        )
        self.alb = elbv2.ApplicationLoadBalancer(
            self,
            "Alb",
            vpc=vpc,
            internet_facing=False,
            vpc_subnets=network.alb_subnets,
            security_group=self.alb_security_group,
        )
        self.listener = self.alb.add_listener(
            "Http",
            port=LISTENER_PORT,
            protocol=elbv2.ApplicationProtocol.HTTP,
            open=False,
            default_action=elbv2.ListenerAction.fixed_response(
                404, content_type="application/json", message_body=NOT_FOUND_BODY
            ),
        )
        self.listener.add_targets(
            "Router",
            priority=10,
            conditions=[
                elbv2.ListenerCondition.path_patterns([EXECUTE_PATH_PATTERN]),
                elbv2.ListenerCondition.http_request_methods(["POST"]),
            ],
            port=ROUTER_PORT,
            protocol=elbv2.ApplicationProtocol.HTTP,
            targets=[self.service],
            health_check=elbv2.HealthCheck(
                path="/health", healthy_http_codes="200", interval=Duration.seconds(15)
            ),
            deregistration_delay=Duration.seconds(10),
        )
