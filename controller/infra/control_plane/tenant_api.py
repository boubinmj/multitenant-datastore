"""CP-04: the tenant API Lambda and the workflows it starts.

The Lambda (lambdas/tenant_api/handler.py) serves the edge admin routes with Lambda proxy
integration. Contract: docs/interfaces/tenant-api.md.

Its ARN goes to SSM (`TENANT_API_ARN_PARAMETER`) so the edge stack can look it up and pass it to
`EdgeApi(tenant_api_function=...)` without a CloudFormation export between the two stacks.

The provision state machine runs the CP-05 workflow (control_plane/provision_workflow.py): KMS
key, owner, .db on the owner, ACTIVE, rollback on failure.
The delete state machine is still a PLACEHOLDER until CP-06. It only finishes the status change
(DELETING -> DELETED, conditional on the old status) so the admin flow works end to end.
The state machine names and input shapes are the contract CP-05/CP-06 keep:
    provision input: {"tenant_id", "quota", "created_at"}
    delete input:    {"tenant_id", "requested_at"}
"""

from pathlib import Path

from aws_cdk import ArnFormat, CfnOutput, Duration, RemovalPolicy, Stack
from aws_cdk import aws_dynamodb as dynamodb
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from aws_cdk import aws_ssm as ssm
from aws_cdk import aws_stepfunctions as sfn
from aws_cdk import aws_stepfunctions_tasks as tasks
from constructs import Construct

from control_plane.provision_workflow import ProvisionSteps
from control_plane.tenants_table import DELETED, DELETING

LAMBDA_DIR = Path(__file__).resolve().parent.parent / "lambdas" / "tenant_api"

FUNCTION_NAME = "mtdb-dev-tenant-api"
PROVISION_STATE_MACHINE_NAME = "mtdb-dev-provision-tenant"
DELETE_STATE_MACHINE_NAME = "mtdb-dev-delete-tenant"
TENANT_API_ARN_PARAMETER = "/mtdb/dev/control-plane/tenant-api-lambda-arn"
# The edge stack (edge/infra): its `ApiId` output is the API the usage plans attach to.
EDGE_STACK_NAME = "EdgeStack"


def _finish_status(
    scope: Construct, construct_id: str, table: dynamodb.ITable, old: str, new: str
) -> sfn.IChainable:
    """Conditional `status: old -> new` on the tenant in the execution input."""
    update = tasks.DynamoUpdateItem(
        scope,
        construct_id,
        table=table,
        key={
            "tenant_id": tasks.DynamoAttributeValue.from_string(
                sfn.JsonPath.string_at("$.tenant_id")
            )
        },
        update_expression="SET #s = :new, updated_at = :now",
        condition_expression="#s = :old",
        expression_attribute_names={"#s": "status"},
        expression_attribute_values={
            ":new": tasks.DynamoAttributeValue.from_string(new),
            ":old": tasks.DynamoAttributeValue.from_string(old),
            ":now": tasks.DynamoAttributeValue.from_string(
                sfn.JsonPath.string_at("$$.State.EnteredTime")
            ),
        },
        result_path=sfn.JsonPath.DISCARD,
    )
    # Status already moved (a retry, or another writer): nothing left to do.
    already = sfn.Succeed(scope, f"{construct_id}AlreadyDone")
    update.add_catch(already, errors=["DynamoDB.ConditionalCheckFailedException"])
    return update


class TenantApi(Construct):
    """The CP-04 Lambda, the workflows it starts, and the SSM parameter with its ARN."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        tenants_table: dynamodb.ITable,
        placement_table: dynamodb.ITable,
        assign_function: _lambda.IFunction,
    ) -> None:
        super().__init__(scope, construct_id)

        # CP-05. Same construct id and name as the CP-04 placeholder, so a deploy updates the
        # state machine in place (a replacement would clash on the fixed name).
        self.provision_steps = ProvisionSteps(
            self,
            "Provision",
            tenants_table=tenants_table,
            placement_table=placement_table,
            assign_function=assign_function,
        )
        self.provision_state_machine = sfn.StateMachine(
            self,
            "ProvisionWorkflow",
            state_machine_name=PROVISION_STATE_MACHINE_NAME,
            comment="CP-05: KMS key, owner, .db on the owner, ACTIVE; rolls back on failure",
            definition_body=sfn.DefinitionBody.from_chainable(self.provision_steps.definition),
            timeout=Duration.minutes(15),
            tracing_enabled=True,
        )
        self.delete_state_machine = sfn.StateMachine(
            self,
            "DeleteWorkflow",
            state_machine_name=DELETE_STATE_MACHINE_NAME,
            comment="PLACEHOLDER until CP-06: marks the tenant DELETED",
            definition_body=sfn.DefinitionBody.from_chainable(
                _finish_status(self, "MarkDeleted", tenants_table, DELETING, DELETED)
            ),
            timeout=Duration.minutes(15),
        )

        log_group = logs.LogGroup(
            self,
            "Logs",
            log_group_name=f"/aws/lambda/{FUNCTION_NAME}",
            retention=logs.RetentionDays.TWO_WEEKS,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.function = _lambda.Function(
            self,
            "Function",
            function_name=FUNCTION_NAME,
            runtime=_lambda.Runtime.PYTHON_3_13,
            architecture=_lambda.Architecture.X86_64,
            handler="handler.lambda_handler",
            code=_lambda.Code.from_asset(str(LAMBDA_DIR), exclude=["__pycache__", "*.pyc"]),
            memory_size=256,
            timeout=Duration.seconds(10),
            tracing=_lambda.Tracing.ACTIVE,
            log_group=log_group,
            environment={
                "TENANTS_TABLE_NAME": tenants_table.table_name,
                "PLACEMENT_TABLE_NAME": placement_table.table_name,
                "PROVISION_STATE_MACHINE_ARN": self.provision_state_machine.state_machine_arn,
                "DELETE_STATE_MACHINE_ARN": self.delete_state_machine.state_machine_arn,
                "EDGE_STACK_NAME": EDGE_STACK_NAME,
            },
            description="CP-04: tenant admin API (create / get / list / suspend / resume / delete)",
        )

        tenants_table.grant_read_write_data(self.function)
        placement_table.grant_read_data(self.function)
        for state_machine in (self.provision_state_machine, self.delete_state_machine):
            state_machine.grant_start_execution(self.function)
            # DescribeExecution: a retry checks whether the earlier attempt failed.
            state_machine.grant_read(self.function)

        # ID-07 usage plans: create / update / delete each tenant's plan and API key on the
        # edge API, and read the edge stack's ApiId output to know which API that is.
        stack = Stack.of(self)
        region = stack.region
        self.function.add_to_role_policy(
            iam.PolicyStatement(
                actions=[
                    "apigateway:GET",
                    "apigateway:POST",
                    "apigateway:PATCH",
                    "apigateway:DELETE",
                    "apigateway:PUT",
                ],
                resources=[
                    f"arn:aws:apigateway:{region}::/usageplans",
                    f"arn:aws:apigateway:{region}::/usageplans/*",
                    f"arn:aws:apigateway:{region}::/apikeys",
                    f"arn:aws:apigateway:{region}::/apikeys/*",
                    f"arn:aws:apigateway:{region}::/tags/*",
                    f"arn:aws:apigateway:{region}::/restapis/*/stages/*",
                ],
            )
        )
        self.function.add_to_role_policy(
            iam.PolicyStatement(
                actions=["cloudformation:DescribeStacks"],
                resources=[
                    stack.format_arn(
                        service="cloudformation",
                        resource="stack",
                        resource_name=f"{EDGE_STACK_NAME}/*",
                        arn_format=ArnFormat.SLASH_RESOURCE_NAME,
                    )
                ],
            )
        )

        ssm.StringParameter(
            self,
            "FunctionArnParameter",
            parameter_name=TENANT_API_ARN_PARAMETER,
            string_value=self.function.function_arn,
            description="CP-04 tenant API Lambda ARN, for the edge admin routes (ID-04)",
        )

        CfnOutput(self, "TenantApiFunctionName", value=self.function.function_name)
        CfnOutput(self, "TenantApiFunctionArn", value=self.function.function_arn)
        CfnOutput(
            self,
            "ProvisionStateMachineArn",
            value=self.provision_state_machine.state_machine_arn,
        )
        CfnOutput(
            self, "DeleteStateMachineArn", value=self.delete_state_machine.state_machine_arn
        )
