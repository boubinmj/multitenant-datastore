# Tenants table (CP-02)

The tenant catalog: does this tenant exist, and what state is it in? Owned by the control
plane; defined in `controller/infra/control_plane/tenants_table.py` (`ControlPlaneStack`).

| | |
|---|---|
| Table name | `mtdb-dev-tenants` (us-east-2) |
| Partition key | `tenant_id` (String) |
| Sort key | none |
| Billing | on demand (`PAY_PER_REQUEST`) |
| Point-in-time recovery | on |
| On `cdk destroy` | table is kept (`RETAIN`) |
| Index | `ByStatus`: partition `status`, sort `tenant_id`, all attributes projected |
| Stack outputs | `TenantsTableName`, `TenantsTableArn` |

## Item

| Attribute | Type | Required | Meaning | Written by |
|---|---|---|---|---|
| `tenant_id` | S | yes | `^[a-z0-9][a-z0-9-]{2,39}$`, e.g. `acme-corp` | CP-04 on create |
| `status` | S | yes | `PROVISIONING`, `ACTIVE`, `SUSPENDED`, `DELETING`, `DELETED` | CP-04, CP-05, CP-06 |
| `schema_ver` | N | yes | last migration applied to the tenant DB; `0` = none. A copy of the DB file's `PRAGMA user_version`, which is the source of truth | CP-04 (0); the worker after each migration (CL-11), forward only |
| `quota` | M | yes | `requests_per_sec` (N, default 10), `burst` (N, 20), `requests_per_day` (N, 100000) | CP-04 |
| `kms_key_arn` | S | once provisioned | ARN of the tenant's KMS key, tagged `mtdb:tenant_id` (the worker's IAM grant relies on that tag); encrypts its S3 backups | CP-05 provision workflow; kept after a delete (CP-06 schedules the key's deletion) |
| `created_at` | S | yes | ISO-8601 UTC, e.g. `2026-12-01T18:02:00Z` | CP-04 on create |
| `updated_at` | S | yes | ISO-8601 UTC, changed on every write | every writer |

Example:

```json
{
  "tenant_id": "acme-corp",
  "status": "ACTIVE",
  "schema_ver": 3,
  "quota": {"requests_per_sec": 10, "burst": 20, "requests_per_day": 100000},
  "kms_key_arn": "arn:aws:kms:us-east-2:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab",
  "created_at": "2026-12-01T18:02:00Z",
  "updated_at": "2026-12-02T15:31:00Z"
}
```

## Status lifecycle

```text
PROVISIONING -> ACTIVE | DELETING
ACTIVE       -> SUSPENDED | DELETING
SUSPENDED    -> ACTIVE | DELETING
DELETING     -> DELETED
DELETED      (final)
```

Change `status` with a conditional update on the old value
(`ConditionExpression: #s = :old`) so two writers can't both win. Only `ACTIVE` tenants
pass the authorizer (ID-03) and the worker guards (CL-04).

## Readers

| Who | Reads | How |
|---|---|---|
| ID-03 authorizer | `status` | `GetItem` by `tenant_id`, cached ~5 s |
| ID-07 usage plans | `quota` | `GetItem` by `tenant_id` |
| Worker cluster (CL-04 guards) | `status` | `GetItem` by `tenant_id` on every request |
| Worker cluster (CL-11 migrations) | `status`; **writes** `schema_ver`, `updated_at` | `UpdateItem` conditional on the row existing and `schema_ver < n`; IAM limits it to these attributes |
| Worker cluster (Litestream replication) | `kms_key_arn` | `GetItem` by `tenant_id` when the worker starts replicating a tenant it owns (after `POST /tenants/{id}`, and on restart of a crashed replicator); the key encrypts the tenant's S3 backups (SSE-KMS). Missing = bucket default encryption. Renaming it needs `TENANTS_KMS_KEY_ATTR` on the worker. |
| CP-04 tenant API | whole item | `GetItem`, `Scan` for the admin list |
| Sweeps / console filters | items in one state | `Query` on `ByStatus` |
