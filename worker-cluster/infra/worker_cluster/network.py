"""CL-01: private network for the worker cluster."""

from aws_cdk import Stack
from aws_cdk import aws_ec2 as ec2
from constructs import Construct

# Last /24 of the VPC, well clear of the subnets CDK numbers from the start.
ALB_SUBNET_CIDR_SUFFIX = "255.0/24"


class WorkerNetwork(Construct):
    """VPC with a single private subnet in one AZ and no internet access.

    Everything runs in that one subnet. The only exception is a second, empty subnet in
    another AZ (CL-08), because an Application Load Balancer must span two AZs. Only the
    router's internal ALB uses it; it has no endpoints and no tasks.

    There is no internet gateway or NAT gateway. Workers reach AWS services only
    through VPC endpoints:

    - Gateway endpoints (free): S3, DynamoDB.
      S3 is also required for ECR image pulls, because ECR stores image layers in S3.
    - Interface endpoints (~$7/month each): ECR API, ECR Docker registry, CloudWatch Logs,
      and X-Ray (CL-14 tracing).
    """

    def __init__(self, scope: Construct, construct_id: str, *, cidr: str = "10.0.0.0/16") -> None:
        super().__init__(scope, construct_id)

        self.vpc = ec2.Vpc(
            self,
            "Vpc",
            ip_addresses=ec2.IpAddresses.cidr(cidr),
            max_azs=1,
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="private",
                    subnet_type=ec2.SubnetType.PRIVATE_ISOLATED,
                    cidr_mask=24,
                ),
            ],
        )

        # Workers and other constructs (CL-02, CL-03) should place resources here.
        self.private_subnets = ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_ISOLATED)

        # CL-08: ALB-only subnet in the second AZ. Isolated like the first: its route table
        # has only the VPC's local route. Made outside the Vpc's subnet_configuration so the
        # endpoints above and the worker tasks stay in one AZ.
        cidr_prefix = cidr.split(".")[:2]
        self.alb_only_subnet = ec2.Subnet(
            self,
            "AlbOnlySubnet",
            vpc_id=self.vpc.vpc_id,
            availability_zone=Stack.of(self).availability_zones[1],
            cidr_block=".".join(cidr_prefix) + "." + ALB_SUBNET_CIDR_SUFFIX,
            map_public_ip_on_launch=False,
        )
        # The ALB (and the edge's VPC link) span both AZs.
        self.alb_subnets = ec2.SubnetSelection(
            subnets=[*self.vpc.isolated_subnets, self.alb_only_subnet]
        )

        # Gateway endpoints: add routes to the private subnet's route table.
        self.vpc.add_gateway_endpoint(
            "S3Endpoint",
            service=ec2.GatewayVpcEndpointAwsService.S3,
            subnets=[self.private_subnets],
        )
        self.vpc.add_gateway_endpoint(
            "DynamoDbEndpoint",
            service=ec2.GatewayVpcEndpointAwsService.DYNAMODB,
            subnets=[self.private_subnets],
        )

        # Interface endpoints: an ENI in the private subnet with private DNS, so the
        # normal service hostnames resolve to it. CDK creates a security group for each
        # that allows HTTPS (443) from inside the VPC.
        interface_endpoints = {
            "EcrApiEndpoint": ec2.InterfaceVpcEndpointAwsService.ECR,
            "EcrDockerEndpoint": ec2.InterfaceVpcEndpointAwsService.ECR_DOCKER,
            "LogsEndpoint": ec2.InterfaceVpcEndpointAwsService.CLOUDWATCH_LOGS,
            # CL-14: the X-Ray daemon sidecars send traces here.
            "XRayEndpoint": ec2.InterfaceVpcEndpointAwsService.XRAY,
            # CL-11: the workers receive from migrations-q and answer CP-11's task tokens.
            "SqsEndpoint": ec2.InterfaceVpcEndpointAwsService.SQS,
            "StepFunctionsEndpoint": ec2.InterfaceVpcEndpointAwsService.STEP_FUNCTIONS,
        }
        for endpoint_id, service in interface_endpoints.items():
            self.vpc.add_interface_endpoint(
                endpoint_id,
                service=service,
                subnets=self.private_subnets,
                private_dns_enabled=True,
            )
