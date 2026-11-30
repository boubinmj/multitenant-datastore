# Control Plane

## Tenants catalog schema (CP-02)

The tenants table answers: **does this tenant exist, and what state is it in?**

| Attribute | DynamoDB type | Meaning |
| --- | --- | --- |
| `tenant_id` | String, partition key | Tenant identifier, for example `acme` |
| `status` | String | `PROVISIONING`, `ACTIVE`, `SUSPENDED`, `DELETING`, or `DELETED` |
| `schema_ver` | Number | Last migration applied; `0` means no migration has been applied |
| `quota` | Map | Per-tenant limits such as `max_db_bytes`, `max_rows`, `statement_timeout_ms`, and `requests_per_sec` |
| `kms_key_arn` | String | ARN of the tenant's dedicated KMS key |
| `created_at` | String | Tenant creation timestamp |
| `updated_at` | String | Most recent tenant update timestamp |

Only `tenant_id` is declared to DynamoDB. The remaining attributes form a documented application contract.

## Status rules

Allowed lifecycle transitions:

```text
PROVISIONING -> ACTIVE
ACTIVE <-> SUSPENDED
ACTIVE -> DELETING
SUSPENDED -> DELETING
DELETING -> DELETED
```

- `PROVISIONING`: Tenant resources are still being created.
- `ACTIVE`: The tenant is available for normal use.
- `SUSPENDED`: The tenant is temporarily disabled.
- `DELETING`: Tenant resources are being removed.
- `DELETED`: Tenant deletion has completed.

## Table settings

- Billing: on-demand (`PAY_PER_REQUEST`)
- Point-in-time recovery: enabled
- Deletion policy: retain the table and catalog on stack destruction
- Query support: a global secondary index keyed by `status` allows components to list tenants in a state

## Placement table schema (CP-03)

| Attribute | DynamoDB type | Meaning |
| --- | --- | --- |
| `tenant_id` | String, partition key | Tenant identifier |
| `owner_task` | String | Current worker task owner |
| `epoch` | Number | Monotonic ownership generation |
| `lease_until` | Number | Lease expiration as Unix time in milliseconds |

