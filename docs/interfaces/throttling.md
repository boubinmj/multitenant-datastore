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

Known limit: the authorizer runs before throttling, so a flooding tenant still invokes the
authorizer Lambda; enabling authorizer result caching would reduce that.
