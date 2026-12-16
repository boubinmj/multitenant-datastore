# Edge observability (ID-11)

Control plane (workflows, controller Lambdas, unowned tenants, replication lag): see
[control-plane-observability.md](control-plane-observability.md) (CP-13).

| What | Where |
|---|---|
| Access logs (JSON, one line per request) | CloudWatch Logs `/mtds/edge/api-access` (14-day retention) |
| Traces | X-Ray: API Gateway stage `dev` + authorizer Lambda |
| Per-tenant metrics | CloudWatch namespace `MTDS/Edge`, dimension `TenantId` |
| Dashboard | CloudWatch dashboard `mtds-edge` (stack output `DashboardUrl`) |
| Alarms | `mtds-edge-5xx`, `mtds-edge-p99-latency`, `mtds-edge-authorizer-throttled` |

Access log fields: `request_id`, `tenant_id`, `role`, `method`, `resource`, `status`,
`latency_ms`, `integration_latency_ms`, `authorizer_latency_ms`, `error_code`, `ip`,
`xray_trace_id`, `time`. Use the `request_id` from any error response to find its log line.

Per-tenant metrics (metric filters on the access log): `Requests`, `Errors4xx`, `Errors5xx`,
`Throttled`, `LatencyMs` by `TenantId`, plus `Unauthenticated` (401s, no tenant).
Each tenant adds a few custom metrics (~$0.30/metric/month), fine at project scale.

    aws logs tail /mtds/edge/api-access --since 10m --region us-east-2
    aws cloudwatch list-metrics --namespace MTDS/Edge --region us-east-2
