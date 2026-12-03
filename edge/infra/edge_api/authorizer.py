"""ID-03: Lambda authorizer function (attached to API Gateway in ID-04)."""

from pathlib import Path

from aws_cdk import Duration
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_lambda as _lambda
from constructs import Construct

AUTHORIZER_DIR = Path(__file__).resolve().parent.parent / "lambdas" / "authorizer"

# Owned by the control plane (CP-02, controller/infra). Fixed name by design.
TENANTS_TABLE_NAME = "mtdb-dev-tenants"
STATUS_CACHE_SECONDS = 5


class TenantAuthorizer(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        user_pool_id: str,
        client_ids: list,
        tenants_table_name: str = TENANTS_TABLE_NAME,
    ) -> None:
        super().__init__(scope, construct_id)

        tenants_table = dynamodb.Table.from_table_name(
            self, "TenantsTable", tenants_table_name
        )

        self.function = _lambda.Function(
            self,
            "AuthorizerFn",
            runtime=_lambda.Runtime.PYTHON_3_13,
            architecture=_lambda.Architecture.X86_64,
            handler="handler.lambda_handler",
            code=_lambda.Code.from_asset(
                str(AUTHORIZER_DIR), exclude=["__pycache__", "*.pyc"]
            ),
            memory_size=256,
            tracing=_lambda.Tracing.ACTIVE,  # ID-11: X-Ray
            timeout=Duration.seconds(5),
            environment={
                "USER_POOL_ID": user_pool_id,
                "ALLOWED_CLIENT_IDS": ",".join(client_ids),
                "TENANTS_TABLE": tenants_table_name,
                "STATUS_CACHE_SECONDS": str(STATUS_CACHE_SECONDS),
            },
            description="ID-03: verifies Cognito JWT + tenant ACTIVE status",
        )

        tenants_table.grant_read_data(self.function)
