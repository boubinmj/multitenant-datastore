from aws_cdk import CfnOutput, Stack
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_ssm as ssm
from constructs import Construct

from edge_api.api import EdgeApi
from edge_api.authorizer import TenantAuthorizer
from edge_api.data_plane import DataPlaneConfig
from edge_api.identity import Identity
from edge_api.observability import EdgeObservability
from edge_api.token_claims import TokenClaims


class EdgeStack(Stack):
    """Edge layer: ID-01 identity, ID-02 claims, ID-03 authorizer, ID-04/06 API."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.identity = Identity(self, "Identity")
        self.token_claims = TokenClaims(
            self, "TokenClaims", user_pool=self.identity.user_pool
        )
        self.authorizer = TenantAuthorizer(
            self,
            "Authorizer",
            user_pool_id=self.identity.user_pool.user_pool_id,
            client_ids=[
                self.identity.sdk_client.user_pool_client_id,
                self.identity.console_client.user_pool_client_id,
            ],
        )
        # ID-10: admin routes -> control-plane tenant API (CP-04), when its SSM parameter is set.
        tenant_api_param = self.node.try_get_context("tenantApiArnParameter")
        tenant_api_fn = None
        if tenant_api_param:
            tenant_api_fn = _lambda.Function.from_function_attributes(
                self,
                "TenantApiFn",
                function_arn=ssm.StringParameter.value_for_string_parameter(self, tenant_api_param),
                same_environment=True,
            )

        self.edge_api = EdgeApi(
            self,
            "EdgeApi",
            authorizer_function=self.authorizer.function,
            data_plane=DataPlaneConfig.from_context(self.node.try_get_context("dataPlane")),
            tenant_api_function=tenant_api_fn,
        )

        self.observability = EdgeObservability(
            self,
            "Observability",
            api=self.edge_api.api,
            access_logs=self.edge_api.access_logs,
            authorizer_function=self.authorizer.function,
        )

        CfnOutput(self, "UserPoolId", value=self.identity.user_pool.user_pool_id)
        CfnOutput(self, "DashboardUrl", value=self.observability.dashboard_url)
        CfnOutput(self, "AccessLogGroup", value=self.edge_api.access_logs.log_group_name)
        CfnOutput(
            self, "SdkClientId", value=self.identity.sdk_client.user_pool_client_id
        )
        CfnOutput(
            self,
            "ConsoleClientId",
            value=self.identity.console_client.user_pool_client_id,
        )
        CfnOutput(self, "HostedUiBaseUrl", value=self.identity.domain.base_url())
        CfnOutput(
            self,
            "AuthorizerFunctionName",
            value=self.authorizer.function.function_name,
        )
        CfnOutput(self, "ApiUrl", value=self.edge_api.api.url)
        CfnOutput(self, "ApiId", value=self.edge_api.api.rest_api_id)
