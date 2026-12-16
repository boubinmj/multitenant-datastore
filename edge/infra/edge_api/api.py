"""ID-04: API Gateway REST API + routes.  ID-06: error contract.

Data routes  (tenant_user):  POST /v1/query | /v1/exec | /v1/batch
Admin routes (admin):        /v1/admin/tenants[/{tenant_id}[/suspend|/resume]]

Until ID-05 (VPC Link to the tenant router) the data routes return a mock 200
that echoes the authorizer context; until CP-04 is connected the admin routes
return 501. Every error uses: {"error": {"code", "message", "request_id"}}.
"""

from aws_cdk import Duration, RemovalPolicy
from aws_cdk import aws_apigateway as apigw
from aws_cdk import aws_lambda as _lambda
from aws_cdk import aws_logs as logs
from constructs import Construct

from edge_api.data_plane import DataPlane, DataPlaneConfig

STAGE_NAME = "dev"

# ID-11: one JSON line per request. status / latency_ms are unquoted so CloudWatch
# metric filters can compare them as numbers.
ACCESS_LOG_FORMAT = (
    '{"request_id":"$context.requestId","tenant_id":"$context.authorizer.tenant_id",'
    '"role":"$context.authorizer.role","method":"$context.httpMethod",'
    '"resource":"$context.resourcePath","status":$context.status,'
    '"latency_ms":$context.responseLatency,'
    '"integration_latency_ms":"$context.integrationLatency",'
    '"authorizer_latency_ms":"$context.authorizer.latency",'
    '"error_code":"$context.error.responseType","ip":"$context.identity.sourceIp",'
    '"xray_trace_id":"$context.xrayTraceId","time":"$context.requestTime"}'
)


def error_body(code: str, message: str) -> str:
    return (
        '{"error": {"code": "%s", "message": "%s", "request_id": "$context.requestId"}}'
        % (code, message)
    )


# (ResponseType, HTTP status, error code, message) — ID-06 error contract
GATEWAY_ERRORS = [
    (apigw.ResponseType.UNAUTHORIZED, "401", "UNAUTHORIZED", "Missing, invalid or expired token"),
    (apigw.ResponseType.ACCESS_DENIED, "403", "FORBIDDEN", "Tenant not active or route not permitted for this role"),
    (apigw.ResponseType.AUTHORIZER_FAILURE, "500", "AUTHORIZER_ERROR", "Authorization service failed"),
    (apigw.ResponseType.BAD_REQUEST_BODY, "400", "INVALID_REQUEST", "Request body failed validation"),
    (apigw.ResponseType.MISSING_AUTHENTICATION_TOKEN, "404", "NOT_FOUND", "Route not found"),
    (apigw.ResponseType.UNSUPPORTED_MEDIA_TYPE, "415", "UNSUPPORTED_MEDIA_TYPE", "Use Content-Type: application/json"),
    (apigw.ResponseType.THROTTLED, "429", "THROTTLED", "Too many requests"),
    (apigw.ResponseType.QUOTA_EXCEEDED, "429", "QUOTA_EXCEEDED", "Request quota exceeded"),
    (apigw.ResponseType.AUTHORIZER_CONFIGURATION_ERROR, "503", "SERVICE_UNAVAILABLE", "Authorization service busy, retry with backoff"),
    (apigw.ResponseType.INVALID_API_KEY, "403", "TENANT_NOT_PROVISIONED", "Tenant has no usage plan yet (ID-07)"),
    (apigw.ResponseType.DEFAULT_4_XX, None, "BAD_REQUEST", "Bad request"),
    (apigw.ResponseType.DEFAULT_5_XX, None, "INTERNAL", "Internal error"),
]

DATA_MOCK_BODY = (
    '{"tenant_id": "$context.authorizer.tenant_id", '
    '"role": "$context.authorizer.role", '
    '"route": "$context.httpMethod $context.resourcePath", '
    '"request_id": "$context.requestId", '
    '"note": "data plane not wired yet (ID-05)"}'
)


def _mock(status: int, body: str) -> apigw.MockIntegration:
    return apigw.MockIntegration(
        request_templates={"application/json": '{"statusCode": %d}' % status},
        passthrough_behavior=apigw.PassthroughBehavior.NEVER,
        integration_responses=[
            apigw.IntegrationResponse(
                status_code=str(status),
                response_templates={"application/json": body},
            )
        ],
    )


class EdgeApi(Construct):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        authorizer_function: _lambda.IFunction,
        tenant_api_function: _lambda.IFunction = None,
        data_plane: DataPlaneConfig = None,
    ) -> None:
        super().__init__(scope, construct_id)

        self.access_logs = logs.LogGroup(
            self,
            "AccessLogs",
            log_group_name="/mtds/edge/api-access",
            retention=logs.RetentionDays.TWO_WEEKS,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.api = apigw.RestApi(
            self,
            "Api",
            rest_api_name="mtds-api",
            description="Multi-tenant datastore edge API (ID-04)",
            endpoint_types=[apigw.EndpointType.REGIONAL],
            cloud_watch_role=True,  # account-level role API Gateway needs for access logs (ID-11)
            api_key_source_type=apigw.ApiKeySourceType.AUTHORIZER,
            deploy_options=apigw.StageOptions(
                stage_name=STAGE_NAME,
                throttling_rate_limit=200,
                throttling_burst_limit=400,
                tracing_enabled=True,
                access_log_destination=apigw.LogGroupLogDestination(self.access_logs),
                access_log_format=apigw.AccessLogFormat.custom(ACCESS_LOG_FORMAT),
            ),
        )

        # ID-03 authorizer. Results are cached 10 s per token so a flooding tenant
        # doesn't exhaust Lambda concurrency for everyone (ID-07 load test).
        # With the Lambda's 30 s status cache, suspension takes effect in <= 15 s (ID-08: 30 s).
        self.authorizer = apigw.TokenAuthorizer(
            self,
            "TokenAuthorizer",
            handler=authorizer_function,
            authorizer_name="mtds-jwt-authorizer",
            results_cache_ttl=Duration.seconds(10),
        )
        # Authorizer settings only reach the stage on a new deployment; fold them
        # into the deployment hash so CDK redeploys whenever they change.
        self.api.latest_deployment.add_to_logical_id({"authorizer_cache_ttl_s": 10})
        auth = dict(
            authorizer=self.authorizer,
            authorization_type=apigw.AuthorizationType.CUSTOM,
        )

        # ---- ID-06: error contract -------------------------------------
        for response_type, status, code, message in GATEWAY_ERRORS:
            self.api.add_gateway_response(
                f"Err{code.title().replace('_', '')}{response_type.response_type}",
                type=response_type,
                status_code=status,
                templates={"application/json": error_body(code, message)},
            )

        # ---- request validation ----------------------------------------
        validator = self.api.add_request_validator(
            "BodyValidator", validate_request_body=True
        )
        statement_schema = apigw.JsonSchema(
            type=apigw.JsonSchemaType.OBJECT,
            required=["sql"],
            additional_properties=False,
            properties={
                "sql": apigw.JsonSchema(type=apigw.JsonSchemaType.STRING, min_length=1, max_length=10000),
                "params": apigw.JsonSchema(type=apigw.JsonSchemaType.ARRAY, max_items=100),
            },
        )
        statement_model = self.api.add_model(
            "StatementModel",
            content_type="application/json",
            model_name="Statement",
            schema=statement_schema,
        )
        batch_model = self.api.add_model(
            "BatchModel",
            content_type="application/json",
            model_name="Batch",
            schema=apigw.JsonSchema(
                type=apigw.JsonSchemaType.OBJECT,
                required=["statements"],
                additional_properties=False,
                properties={
                    "statements": apigw.JsonSchema(
                        type=apigw.JsonSchemaType.ARRAY,
                        min_items=1,
                        max_items=50,
                        items=statement_schema,
                    )
                },
            ),
        )

        # ---- data routes (tenant users) --------------------------------
        v1 = self.api.root.add_resource("v1")
        # ID-05: proxy to the data plane when configured (cdk.json context), else mock.
        self.data_plane = DataPlane(self, "DataPlane", config=data_plane) if data_plane else None
        mock_integration = _mock(200, DATA_MOCK_BODY)
        batch_unsupported = _mock(
            501, error_body("NOT_IMPLEMENTED", "Batch is not supported by the data plane yet")
        )
        for route, model in (("query", statement_model), ("exec", statement_model), ("batch", batch_model)):
            proxied = self.data_plane.integration_for(route) if self.data_plane else None
            if proxied is not None:
                integration = proxied
            elif self.data_plane:
                integration = batch_unsupported
            else:
                integration = mock_integration
            method = v1.add_resource(route).add_method(
                "POST",
                integration,
                request_validator=validator,
                api_key_required=True,
                request_models={"application/json": model},
                method_responses=[
                    apigw.MethodResponse(status_code="200"),
                    apigw.MethodResponse(status_code="501"),
                ],
                **auth,
            )
            if proxied is not None:
                self.data_plane.attach(method)

        # ---- admin routes (admins) -> Tenant API (CP-04) ---------------
        if tenant_api_function is not None:
            admin_integration = apigw.LambdaIntegration(tenant_api_function)
            admin_responses = None
        else:
            admin_integration = _mock(
                501, error_body("NOT_IMPLEMENTED", "Tenant API (CP-04) not connected yet")
            )
            admin_responses = [apigw.MethodResponse(status_code="501")]

        def admin(resource, method):
            resource.add_method(method, admin_integration, method_responses=admin_responses, **auth)

        tenants = v1.add_resource("admin").add_resource("tenants")
        admin(tenants, "GET")
        admin(tenants, "POST")
        tenant = tenants.add_resource("{tenant_id}")
        admin(tenant, "GET")
        admin(tenant, "DELETE")
        admin(tenant.add_resource("suspend"), "POST")
        admin(tenant.add_resource("resume"), "POST")

        # ---- catch-all: unknown routes -> 404 NOT_FOUND (ID-06) --------
        # Without this, an unknown path sent WITH an Authorization header
        # comes back as a 403 signature error instead of 404.
        not_found = _mock(404, error_body("NOT_FOUND", "Route not found"))
        not_found_responses = [apigw.MethodResponse(status_code="404")]
        not_found_options = apigw.MethodOptions(method_responses=not_found_responses)
        # The root needs its own ANY. add_proxy() on the root also adds ANY to
        # "/", but without the proxy's default integration, so "/" got a bare
        # MOCK with no request template and every call to the base URL failed
        # with a 500 API_CONFIGURATION_ERROR ("Unable to parse statusCode").
        # add_proxy() skips the root when it already has ANY.
        self.api.root.add_method("ANY", not_found, method_responses=not_found_responses)
        for parent in (self.api.root, v1):
            parent.add_proxy(
                default_integration=not_found,
                any_method=True,
                default_method_options=not_found_options,
            )
