# Per-tenant throttling + quotas (ID-07)

Every tenant has its own API Gateway **usage plan** (`mtds-tenant-<tenant_id>`) and API key.
The authorizer returns the key as `usageIdentifierKey` (API key source = `AUTHORIZER`), so
clients never send a key; the tenant comes from their Cognito token.

Limits come from the tenant record in `mtdb-dev-tenants`:

| `quota` field | Meaning | Default |
|---|---|---|
| `requests_per_sec` | steady-state rate limit | 10 |
| `burst` | burst bucket size | 2 × rate |
| `requests_per_day` | daily quota | 100000 |

Only data routes (`/v1/query|exec|batch`) are metered. Over the rate limit → `429 THROTTLED`,
over the daily quota → `429 QUOTA_EXCEEDED`, no plan yet → `403 TENANT_NOT_PROVISIONED`.
The stage also has a global cap of 200 rps / 400 burst.

```bash
make edge-tenant-usage TENANT=tenant-a            # create / update after quota changes
make edge-tenant-usage TENANT=tenant-a CMD=show   # limits + today's usage
make edge-tenant-usage TENANT=tenant-a CMD=remove # on tenant delete
```

**Control plane (CP-04):** on tenant create, quota change and delete, call
`edge_api.tenant_usage.ensure(tenant_id)` / `remove(tenant_id)` (or run the make target).

Authorizer results are cached 10 s per token, so a flooding tenant does not invoke the
authorizer Lambda on every request and cannot exhaust Lambda concurrency for other tenants.
Trade-off: a suspended tenant is blocked within ~15 s (10 s cache + 5 s status cache), meeting ID-08's 30 s target.

## Load test

```bash
NOISY_TOKEN=... QUIET_TOKEN=... python edge/scripts/loadtest.py --api <ApiUrl>
```

Defaults to 5 workers. The account currently has a Lambda concurrency limit of **10**,
shared by every Lambda in the account (authorizer, Tenant API, cluster). Above that, the
authorizer is throttled and *all* tenants get `503 SERVICE_UNAVAILABLE`, so a quota
increase (Service Quotas -> Lambda -> Concurrent executions) is needed for real load.
