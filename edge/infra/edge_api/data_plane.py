"""ID-05: private integration from the edge API to the data plane (router ALB).

Off by default. When cdk.json context "dataPlane" is filled in, /v1/query and /v1/exec become
HTTP_PROXY integrations over a VPC link V2 to the ALB. tenant_id always comes from the
authorizer (token), never from the client.

HTTP_PROXY passes backend responses through unchanged, so the router must return errors in
the edge format ({"error": {code, message, request_id}}) and retry WRONG_OWNER itself.
"""

from dataclasses import dataclass

from aws_cdk import Duration
from aws_cdk import aws_apigateway as apigw
from aws_cdk import aws_apigatewayv2 as apigwv2
from aws_cdk import aws_ec2 as ec2
from constructs import Construct

REQUIRED_KEYS = ("albDns", "targetArn", "vpcId", "subnetIds", "albSecurityGroupId")


def load_balancer_arn(arn: str) -> str:
    """API Gateway's IntegrationTarget needs the load balancer ARN, not a listener ARN.

    ...:listener/app/NAME/LB_ID/LISTENER_ID  ->  ...:loadbalancer/app/NAME/LB_ID
    """
    if ":listener/" not in arn:
        return arn
    prefix, rest = arn.split(":listener/", 1)
    kind, name, lb_id = rest.split("/")[:3]
    return f"{prefix}:loadbalancer/{kind}/{name}/{lb_id}"


@dataclass(frozen=True)
class DataPlaneConfig:
    alb_dns: str
    target_arn: str  # load balancer ARN (API Gateway rejects listener ARNs)
    vpc_id: str
    subnet_ids: tuple
    alb_security_group_id: str
    port: int = 80
    scheme: str = "http"
    execute_path: str = "/tenants/{tenant_id}/execute"
    batch_path: str = None

    @classmethod
    def from_context(cls, ctx):
        if not ctx:
            return None
        missing = [k for k in REQUIRED_KEYS if not ctx.get(k)]
        if missing:
            raise ValueError(f"cdk.json context dataPlane is missing: {', '.join(missing)}")
        return cls(
            alb_dns=ctx["albDns"],
            target_arn=load_balancer_arn(ctx["targetArn"]),
            vpc_id=ctx["vpcId"],
            subnet_ids=tuple(ctx["subnetIds"]),
            alb_security_group_id=ctx["albSecurityGroupId"],
            port=int(ctx.get("port", 80)),
            scheme=ctx.get("scheme", "http"),
            execute_path=ctx.get("executePath", "/tenants/{tenant_id}/execute"),
            batch_path=ctx.get("batchPath"),
        )


class DataPlane(Construct):
    def __init__(self, scope: Construct, construct_id: str, *, config: DataPlaneConfig) -> None:
        super().__init__(scope, construct_id)
        self.config = config

        self.security_group = ec2.CfnSecurityGroup(
            self,
            "VpcLinkSg",
            group_description="Edge API VPC link (ID-05) to data plane ALB",
            vpc_id=config.vpc_id,
            security_group_egress=[
                ec2.CfnSecurityGroup.EgressProperty(
                    ip_protocol="tcp",
                    from_port=config.port,
                    to_port=config.port,
                    destination_security_group_id=config.alb_security_group_id,
                )
            ],
        )
        ec2.CfnSecurityGroupIngress(
            self,
            "AlbFromVpcLink",
            group_id=config.alb_security_group_id,
            ip_protocol="tcp",
            from_port=config.port,
            to_port=config.port,
            source_security_group_id=self.security_group.attr_group_id,
            description="Edge API VPC link (ID-05)",
        )
        self.vpc_link = apigwv2.CfnVpcLink(
            self,
            "VpcLink",
            name="mtds-edge-data-plane",
            subnet_ids=list(config.subnet_ids),
            security_group_ids=[self.security_group.attr_group_id],
        )

    def integration_for(self, route: str):
        """HTTP_PROXY integration for a data route, or None if the data plane has no such endpoint."""
        path = self.config.batch_path if route == "batch" else self.config.execute_path
        if not path:
            return None
        return apigw.Integration(
            type=apigw.IntegrationType.HTTP_PROXY,
            integration_http_method="POST",
            uri=f"{self.config.scheme}://{self.config.alb_dns}:{self.config.port}{path}",
            options=apigw.IntegrationOptions(
                request_parameters={
                    "integration.request.path.tenant_id": "context.authorizer.tenant_id",
                    "integration.request.header.X-Tenant-Id": "context.authorizer.tenant_id",
                    "integration.request.header.X-Request-Id": "context.requestId",
                },
                timeout=Duration.seconds(29),
            ),
        )

    def attach(self, method: apigw.Method) -> None:
        """Point a method's integration at the ALB through the VPC link V2."""
        cfn = method.node.default_child
        cfn.add_property_override("Integration.ConnectionType", "VPC_LINK")
        cfn.add_property_override("Integration.ConnectionId", self.vpc_link.ref)
        cfn.add_property_override("Integration.IntegrationTarget", self.config.target_arn)
