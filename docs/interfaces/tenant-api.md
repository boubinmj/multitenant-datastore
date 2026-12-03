# Tenant API contract (CP-04 ↔ edge admin routes ↔ admin console)

Admin routes on the edge API (ID-04) forward to the CP-04 Lambda with **Lambda proxy
integration** once it is passed as `tenant_api_function`. The authorizer has already
checked the caller is an `admin`; the Lambda does not need to re-verify the token.

## What the Lambda receives (API Gateway REST proxy event)

| Field | Example |
|---|---|
| `event["httpMethod"]` | `"POST"` |
| `event["resource"]` | `"/v1/admin/tenants/{tenant_id}/suspend"` |
| `event["pathParameters"]["tenant_id"]` | `"acme-corp"` |
| `event["body"]` | JSON string (create only) |
| `event["requestContext"]["authorizer"]["role"]` | `"admin"` |
| `event["requestContext"]["requestId"]` | use as `request_id` in errors |

The Lambda returns `{"statusCode": int, "headers": {"Content-Type": "application/json"}, "body": json.dumps(...)}`.

## Routes

| Method | Resource | Body | Success |
|---|---|---|---|
| GET | `/v1/admin/tenants` | – | 200 `{"tenants": [Tenant, ...]}` |
| POST | `/v1/admin/tenants` | `{"tenant_id": "acme-corp", "quota": {"requests_per_sec": 10}}` | 202 `{"tenant": Tenant}` (status `PROVISIONING`) |
| GET | `/v1/admin/tenants/{tenant_id}` | – | 200 `{"tenant": Tenant}` |
| DELETE | `/v1/admin/tenants/{tenant_id}` | – | 202 `{"tenant": Tenant}` (status `DELETING`) |
| POST | `/v1/admin/tenants/{tenant_id}/suspend` | – | 200 `{"tenant": Tenant}` (status `SUSPENDED`) |
| POST | `/v1/admin/tenants/{tenant_id}/resume` | – | 200 `{"tenant": Tenant}` (status `ACTIVE`) |

`tenant_id`: 3–40 chars, lowercase letters, digits, hyphens (`^[a-z0-9][a-z0-9-]{2,39}$`).

## Tenant object

```json
{
  "tenant_id": "acme-corp",
  "status": "ACTIVE",
  "schema_ver": 3,
  "owner_task": "worker-1/7f3a",
  "lag_ms": 42,
  "quota": {"requests_per_sec": 10, "burst": 20, "requests_per_day": 100000},
  "created_at": "2026-12-01T18:02:00Z",
  "updated_at": "2026-12-02T15:31:00Z"
}
```

`status`, `schema_ver`, `quota`, timestamps come from `mtdb-dev-tenants`; `owner_task` / `lag_ms`
from the placement table (`null` if not placed yet). The console shows `—` for nulls.

## Errors

Same shape as the edge (docs/interfaces/errors.md):
`{"error": {"code": "...", "message": "...", "request_id": "..."}}`

| Status | `code` | When |
|---|---|---|
| 400 | `INVALID_REQUEST` | bad body / invalid `tenant_id` |
| 404 | `TENANT_NOT_FOUND` | unknown tenant |
| 409 | `TENANT_EXISTS` / `INVALID_STATE` | create duplicate / e.g. resume an ACTIVE tenant |

## Side effects the edge relies on

- Status changes are written to `mtdb-dev-tenants.status`. The authorizer enforces them within ~15 s.
- On create / quota change call `edge_api.tenant_usage.ensure(tenant_id)`; on delete
  `remove(tenant_id)` (ID-07 usage plans), or ask Khushi to wire it.
