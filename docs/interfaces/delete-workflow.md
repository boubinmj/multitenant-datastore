# Delete workflow and suspend (CP-06)

The Step Functions state machine `mtdb-dev-delete-tenant` (us-east-2) that turns a `DELETING`
tenant into a `DELETED` one, and how suspend works. Started by the tenant API (CP-04) on
`DELETE /v1/admin/tenants/{id}`. Defined in `controller/infra/control_plane/delete_workflow.py`
(`ControlPlaneStack`), step code in `controller/infra/lambdas/delete/`.

**Done when (issue #8):** suspend flips status (takes effect within the authorizer's 30 s
cache); delete releases placement, removes the S3 prefix, schedules KMS key deletion, marks
`DELETED`.

## Suspend (no workflow)

Suspend and resume are a single conditional status write, so they need no state machine. The
tenant API does them synchronously (`POST .../suspend`: `ACTIVE -> SUSPENDED`; `.../resume`:
`SUSPENDED -> ACTIVE`, [tenant-api.md](tenant-api.md)). Nothing else has to change:

| Who | Sees the new status | So a suspended tenant |
|---|---|---|
| ID-03 authorizer | within ~15 s: 5 s status cache in the Lambda + 10 s API Gateway result cache (`edge/infra/edge_api/api.py`) | gets `403` at the edge |
| Worker guards (CL-04) | on the next request: `status` is read on every `/execute` | gets `403 TENANT_NOT_ACTIVE` |

The tenant keeps its lease, its file, its backups and its key, so resume is instant. The
placement controller only rebalances `ACTIVE` tenants, so a suspended tenant stays where it is.

## Input and names

Unchanged from CP-04: `{"tenant_id", "requested_at"}`. Execution names are
`delete-<tenant_id>-<updated_at>`; after a failed run, the client's next `DELETE` starts `-r1`,
`-r2`, ... (up to 5 attempts, then `500 WORKFLOW_FAILED`). Before starting the run, the API has
already written `DELETING` and removed the tenant's usage plan and API key (ID-07), so the edge
stops the tenant at once.

## Steps

| # | State | What it does | Changes |
|---|---|---|---|
| 0 | `LoadTenant`, `CheckTenant` | Consistent read of the tenants row. No row: fail `TenantNotFound`. `DELETED`: succeed (nothing to do). Any other status but `DELETING`: fail `TenantNotDeleting` (only the API starts a delete) | |
| 1 | `ListWorkers` | Lambda `mtdb-dev-placement-assign` (CP-07): the live owner, then every running worker task. `NoWorkerAvailable` is not an error here: `NoWorkers` carries on with an empty list | |
| 2 | `ReleaseOnWorkers` | Lambda `mtdb-dev-delete-release-tenant` (inside the worker VPC): `DELETE /tenants/{id}` on the owner and every running task (below). **Fails closed:** unless the live owner confirms with `200`, the run stops here, before anything is deleted | worker: lease released, replication stopped, `.db` removed |
| 3 | `DeleteBackups` | Lambda `mtdb-dev-delete-backups` (outside the VPC): lists and deletes everything under `tenants/{id}/` in the tenant bucket, every `gen-{epoch}/`. Loops (`BackupsGone?`) while a call stops early near its timeout | S3: tenant prefix emptied |
| 4 | `HasKey?`, `ScheduleKeyDeletion` | If the row has `kms_key_arn` (CP-05), schedule the key's deletion in 7 days (the KMS minimum). If scheduling fails, `DescribeKey`: a key already `PendingDeletion` (a retried run) counts as done | KMS: key `PendingDeletion` |
| 5 | `MarkDeleted` | `DELETING -> DELETED`, conditional on the status. A failed condition goes back to step 0 | tenants: `status` |

`kms_key_arn` stays on the row after the delete, so an operator can still `CancelKeyDeletion`
within the 7 days. The bucket is not versioned, so the backups themselves cannot be recovered.

**The placement row is not deleted.** Epochs must never go back
([placement-table.md](placement-table.md)): a deleted row would restart at epoch 1. "Releasing
placement" is the worker's `release(lease)`, which leaves `{"tenant_id", "epoch"}`. Tenant ids are
never reused, so the row stays as it is.

## Retries and failures

| Error | Where | Handling |
|---|---|---|
| `NoWorkerAvailable` (no running task) | ListWorkers | not an error: nothing to release |
| `WorkerUnavailable` (owner unreachable, timeout, truncated reply or 5xx) | ReleaseOnWorkers | 4 retries, 5 s, 10 s, 20 s, 40 s. A dead owner's lease lapses in 30 s and it drops off the next list |
| `WorkerDeleteUnsupported` (the live owner answers `405`, or `404` with no error code: no endpoint) | ReleaseOnWorkers | no retry; fails the run before `DeleteBackups`. Tenant stays `DELETING`, backups and key untouched |
| unreachable or truncated reply from a task that is **not** the owner | ReleaseOnWorkers | logged in `skipped`; it holds no lease, its file is stale |
| `405` from a task that is **not** the owner | ReleaseOnWorkers | logged in `unsupported` and skipped (`-c requireWorkerDelete=true` makes it fail instead) |
| `TenantNotDeleting` (a worker reads another status) | ReleaseOnWorkers | fails the run: the row and the worker disagree |
| `BackupDeleteFailed` (S3 refused some keys) | DeleteBackups | 3 retries, 5 s then 10 s then 20 s |
| Lambda service errors | all Lambdas | CDK defaults |
| anything else | any step | `DeleteFailed`: the tenant stays `DELETING` |

Nothing is rolled back: every step only moves forward and is safe to run again, so the next
`DELETE` from the client (`-r1`) picks up where the failed run stopped.

## Worker endpoint: `DELETE /tenants/{id}` (built)

Built: `delete_tenant` in `worker-cluster/service/app/main.py`, with how-to-use notes in the
worker cluster readme ("Delete"). `release_tenant` calls it; it answers in the edge error format
(`{"error": {"code", ...}}`):

1. Read the tenant's status from the tenants table. Anything but `DELETING` or `DELETED`:
   `409 TENANT_NOT_DELETING`, and change nothing. (A call for a live tenant must never wipe it.)
   Table unreachable: `503`.
2. Take the tenant lock, so a running statement finishes first.
3. Stop Litestream for the tenant (no final sync needed: its backups are being deleted).
4. If this task holds the lease: drop it locally (stop renewing) and `release(lease)` (keeps the
   epoch). `LeaseLost` is fine: someone else's lease, or already gone.
5. Remove `{id}.db`, `-wal` and `-shm`.
6. Answer `200 {"tenant_id", "released": bool, "removed": bool}`. Idempotent: a task with
   nothing for the tenant answers `200` with both `false`.

As built, two more answers can come back, both `503` (from the owner: `WorkerUnavailable`,
retried): `TENANT_RESTORING` while an `adopt` is restoring the tenant on that task, and
`PLACEMENT_UNAVAILABLE` when the release couldn't be written. In that case the files are
already removed and Litestream stopped, the lease is no longer renewed and lapses within 30 s,
and the retry answers `200`. Also removed: Litestream's local `.{id}.db-litestream` directory.

The two gaps listed with this contract are closed:

- `POST /tenants/{id}` and `adopt` refuse a tenant that is `DELETING` or `DELETED` with
  `403 TENANT_NOT_ACTIVE`. Both check under the tenant lock that `DELETE` also takes, so a
  provision run already inside `CreateDb` either finishes before the `DELETE` (which then drops
  it) or sees `DELETING` and backs off. To `create_db` a `403` is a failed answer
  (`WorkerUnavailable`), so that provision run fails, which is right for a deleted tenant.
- The heartbeat needed no change: it renews only leases the task holds, `DELETE` drops the
  lease, and the refusals above stop a new one being taken. A `DELETING` tenant keeps its lease
  until `DELETE` reaches its owner, on purpose: the owner must be there to answer it.

**Tenants left in `DELETING` before the endpoint shipped** (their runs failed at step 2 with
`WorkerDeleteUnsupported`): once the workers are deployed with it, the client's next `DELETE`
starts the next attempt (`-r1`, ...) and finishes. Each failed attempt used one of the API's 5
attempts (after that `500 WORKFLOW_FAILED`).

A tenant with **no live owner** (never placed, or its lease already released or lapsed) is not
blocked: nobody replicates it, so a `405` from the other tasks is only logged in `unsupported`.
Deploy with the CDK context value `requireWorkerDelete=true` (or set `REQUIRE_WORKER_DELETE = True`
in `delete_workflow.py`) once every worker has the endpoint, so those fail too instead of leaving
stale files.

## Cross-stack inputs (SSM)

Read at deploy time, published by the worker cluster stack:

| Parameter | Used for |
|---|---|
| `/mtdb/dev/worker-cluster/vpc-id`, `/private-subnet-id` | the `release_tenant` Lambda |
| `/mtdb/dev/worker-cluster/tenant-bucket-name` | the `delete_backups` Lambda (new in CP-06) |
| `/mtdb/dev/worker-cluster/cluster-name`, `/service-name` | ListWorkers (the CP-07 assign Lambda) |

Deploy order: WorkerClusterStack (it publishes the new bucket parameter), then
ControlPlaneStack.

## IAM

- `release_tenant`: no AWS permissions; security group egress to `:8080` only.
- `delete_backups`: `s3:ListBucket` with `s3:prefix` limited to `tenants/*`, and
  `s3:DeleteObject` on `tenants/*`. Never `migrations/`.
- State machine: `kms:ScheduleKeyDeletion`, `kms:DescribeKey` on keys in the account; the tenants
  table; invoke on the three Lambdas. No `dynamodb:DeleteItem` anywhere.
