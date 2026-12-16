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
| GET | `/v1/admin/tenants` | – (query: `limit`, `cursor`, `status`; see Paging) | 200 `{"tenants": [Tenant, ...], "next_cursor": "..." \| null}` |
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

## Retries and state rules (CP-04)

| Request | Tenant status | Result |
|---|---|---|
| create | does not exist | 202, writes `PROVISIONING`, starts `mtdb-dev-provision-tenant` |
| create (same body again) | `PROVISIONING`, same quota | 202 again: treated as a retry, no second workflow |
| create | any other case | 409 `TENANT_EXISTS` (ids are never reused, even after `DELETED`) |
| suspend | `ACTIVE` / `SUSPENDED` | 200 (`SUSPENDED` is a no-op) |
| resume | `SUSPENDED` | 200; anything else is 409 `INVALID_STATE` |
| delete | `PROVISIONING` / `ACTIVE` / `SUSPENDED` | 202, writes `DELETING`, starts `mtdb-dev-delete-tenant` |
| delete | `DELETING` / `DELETED` | 202 again, no second workflow |

Status writes are conditional on the old status. Workflow execution names come from the item
(`provision-<tenant>-<created_at>`, `delete-<tenant>-<updated_at>`), then `-r1`, `-r2`, ... for
later attempts. On a retry the Lambda looks at the existing attempt:

- `RUNNING` or `SUCCEEDED`: nothing new is started.
- `FAILED`, `TIMED_OUT` or `ABORTED`: the next attempt name is started, so a retry recovers a
  tenant left in `PROVISIONING` or `DELETING` by a failed workflow.
- After 5 failed attempts it stops and answers 500 `WORKFLOW_FAILED`; an operator has to look.

So a retry after a failed `StartExecution` starts the missing run, and a retry while a run is
in progress starts nothing. CP-05 / CP-06 workflows must be safe to run again from the start.

## Paging (GET /v1/admin/tenants)

| Query | Meaning |
|---|---|
| `limit` | 1–100, default 50. One DynamoDB read of at most `limit` items per call. |
| `cursor` | `next_cursor` from the previous page; opaque. Only valid with the same `status`. |
| `status` | Only tenants in that status, from the `ByStatus` index, in `tenant_id` order across pages. |

`next_cursor` is `null` on the last page. Without `status`, each page is sorted by `tenant_id`,
but pages follow DynamoDB scan order, so the full list is not globally sorted. A page can come
back with fewer than `limit` tenants (or none) while `next_cursor` is still set; keep going
until it is `null`.

Workflows: [provision-workflow.md](provision-workflow.md) (CP-05) and
[delete-workflow.md](delete-workflow.md) (CP-06). Suspend and resume start no workflow.

Workflow input (what CP-05 / CP-06 receive):
`{"tenant_id", "quota", "created_at"}` for provision, `{"tenant_id", "requested_at"}` for delete.

The Lambda ARN is in SSM at `/mtdb/dev/control-plane/tenant-api-lambda-arn` (stack
`ControlPlaneStack`).

## Side effects the edge relies on

- Status changes are written to `mtdb-dev-tenants.status`. The authorizer enforces them within ~15 s.
- ID-07 usage plans: the tenant API does this itself (`controller/infra/lambdas/tenant_api/usage_plans.py`,
  same names and limits as `edge_api.tenant_usage`, checked by a test). Create makes the
  tenant's plan + API key from its quota before starting provisioning; delete removes them before
  starting the delete workflow. Both are idempotent and run again on a retried request. The edge
  API is found through the `ApiId` output of `EdgeStack`, so the edge must be deployed first.
  There is no quota-change route yet; when one is added it calls the same `ensure`.
