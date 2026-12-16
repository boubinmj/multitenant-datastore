# Provision workflow (CP-05)

The Step Functions state machine `mtdb-dev-provision-tenant` (us-east-2) that turns a
`PROVISIONING` tenant into an `ACTIVE` one. Started by the tenant API (CP-04) on
`POST /v1/admin/tenants`. Defined in `controller/infra/control_plane/provision_workflow.py`
(`ControlPlaneStack`).

## Input and names

Unchanged from CP-04: `{"tenant_id", "quota", "created_at"}`. Execution names are
`provision-<tenant_id>-<created_at>`; after a failed run, the client's next create starts
`-r1`, `-r2`, ... (up to 5 attempts, then `500 WORKFLOW_FAILED`). Every run starts by reading
the tenants row, so any attempt can run from the start.

## Steps

| # | State | What it does | Writes |
|---|---|---|---|
| 0 | `LoadTenant`, `CheckTenant` | Consistent read of the tenants row. No row: fail `TenantNotFound`. `ACTIVE`: succeed (nothing to do). Any other status but `PROVISIONING` (a `DELETING` tenant): succeed and leave it to CP-06 | |
| 1 | `CreateKey`, `SaveKeyArn` | Creates a symmetric KMS key tagged `mtdb:tenant_id=<id>`, then stores its ARN in `kms_key_arn`, conditional on `PROVISIONING` and no key yet. If the row already has a key (a retry), `UseSavedKey` reuses it | tenants: `kms_key_arn` |
| 2 | `PickOwner` | Lambda `mtdb-dev-placement-assign` (CP-07 placement controller, [placement-controller.md](placement-controller.md)): the live owner (if the placement table shows one), then every running worker task, least loaded first | |
| 3 | `CreateDb` | Lambda `mtdb-dev-provision-create-db` (inside the worker VPC): `POST /tenants/{id}` on each candidate until one answers `201` (took the lease, created the `.db`), or `409 TENANT_EXISTS` **and** the placement table shows that task holding a live lease (consistent read; a lease within 2 s of expiry doesn't count). The worker sends `TENANT_EXISTS` before it checks the lease, so the file alone proves nothing | worker: lease + `.db` |
| 4 | `MarkActive` | `PROVISIONING` -> `ACTIVE`, conditional on the status and on this run's key | tenants: `status` |

A failed conditional write sends the run back to step 0, which decides again from the row. So a
`DELETE` that arrives mid-provision wins: the run ends without flipping the tenant to `ACTIVE`,
and the key stays on the row for the delete workflow.

## Retries

| Error | Where | Retry |
|---|---|---|
| `NoWorkerAvailable` | PickOwner | 4 times, from 10 s apart (covers a worker restart) |
| `WorkerUnavailable` (timeout, refused, 5xx) | CreateDb | 3 times, 5 s then 10 s then 20 s |
| Lambda service errors | both Lambdas | CDK defaults |
| `NoOwnerAccepted` (every task said `WRONG_OWNER`) | CreateDb | none: rollback |
| `NoLiveLease` (a task has the `.db` but no live lease, and no other task took the tenant) | CreateDb | none: rollback |

## Rollback ("clean state")

Any other failure after the key exists:

1. `RemoveKeyArn`: removes `kms_key_arn` from the row, conditional on `PROVISIONING` and this key.
2. `ScheduleKeyDeletion`: the key is deleted after 7 days (the KMS minimum; it can be recovered
   until then with `CancelKeyDeletion`).
3. `ProvisionFailed`: the run fails with the step's error and cause.

The tenant is left `PROVISIONING` with no key, so the next create retry starts from a clean row.
If the status already moved on (`DELETING`), the key stays on the row and CP-06 deletes it.

Not rolled back: a lease and an empty `.db` already on a worker. The worker has no endpoint to
drop them. While the lease is live, a retry goes back to the same task (live owner first) and
accepts its `409 TENANT_EXISTS`. Once the lease has lapsed, the file is stale: `create_db` skips
that task and places the tenant on another one, or fails with `NoLiveLease` if there is none.
Two worker changes would close this: re-acquire the lease in `POST /tenants/{id}` when the file
exists but nobody owns the tenant, and a `DELETE /tenants/{id}` (release lease, remove file).
CP-06 defines that endpoint and already calls it on delete ([delete-workflow.md](delete-workflow.md)).

## Cross-stack inputs (SSM)

Read at deploy time, published by the worker cluster stack:

| Parameter | Value |
|---|---|
| `/mtdb/dev/worker-cluster/vpc-id` | worker VPC |
| `/mtdb/dev/worker-cluster/private-subnet-id` | subnet for the `create_db` Lambda |
| `/mtdb/dev/worker-cluster/cluster-name` | ECS cluster of the workers |
| `/mtdb/dev/worker-cluster/service-name` | ECS service of the workers |

Deploy order: WorkerClusterStack (with the parameters), then ControlPlaneStack.

## Not covered yet

- **Placement policy.** Assign is CP-07's ([placement-controller.md](placement-controller.md)).
  The worker still takes the lease itself on `POST /tenants/{id}`.
- **Restore / replication (CL-06, CL-07).** The worker creates an empty `.db`; starting
  Litestream for the tenant's `gen-{epoch}` path with its KMS key is CL-07's part. The worker
  task role will need `kms:Encrypt`/`Decrypt`/`GenerateDataKey` on tenant keys then.
