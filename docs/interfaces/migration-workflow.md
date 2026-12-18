# Canary migration workflow (CP-11)

The state machine `mtdb-dev-migrate-tenants` (us-east-2) rolls a schema migration out to
every tenant. It runs the migration on the canary tenants first, then on the rest in waves, and
halts when a wave has too many failures. Defined in
`controller/infra/control_plane/migration_workflow.py` (`ControlPlaneStack`). The step Lambdas
are in `controller/infra/lambdas/migrate/`.

**Done when (issue #15):** the workflow uploads `up.sql` to `migrations/v{n}/`, runs canary
tenants first and then waves, halts when a failure threshold is crossed, and updates
`schema_ver` per tenant.

```
Plan ──► Waves (one at a time; wave 0 is the canary wave)
          │
          ├─ Tenants (the whole wave at once, up to 40)
          │     SendMigration ── sendMessage.waitForTaskToken ──► mtdb-dev-migrations-q ──► worker (CL-11)
          │       ├─ SendTaskSuccess {"tenant_id", "schema_ver"} ──► Migrated
          │       └─ SendTaskFailure (MigrationFailed) / no answer in 10 min ──► NotMigrated
          ▼
         EvaluateWave ──► TooManyFailures? ── yes ──► FailureThresholdExceeded (Fail)
                                             └ no ──► next wave
──► Done (Succeed)
```

## Starting a rollout

Nothing starts the workflow on its own. An operator starts it:

```sh
# Version 1: upload the SQL, then migrate every ACTIVE / SUSPENDED tenant at schema_ver 0.
make controller-migrate VERSION=1 SQL=path/to/0001_add_tag.sql

# The same, with an explicit canary, waves of 5, and up to 20% of a wave allowed to fail.
python controller/scripts/migrate.py --version 1 --sql-file path/to/0001_add_tag.sql \
  --canary acme --wave-size 5 --threshold 20 --wait

# Retry only some tenants. The SQL is already uploaded, so leave --sql-file out.
make controller-migrate VERSION=1 TENANTS=globex,initech
```

Or start it directly, for example from the Step Functions console:

```json
{"version": 1, "sql": "alter table notes add column tag text", "wave_size": 10}
```

### Input

| Field | Default | Meaning |
|---|---|---|
| `version` | required | Target `schema_ver` n. Tenants at n-1 are migrated |
| `sql` | none | The text of `up.sql`. It is uploaded to `migrations/v{n}/up.sql` in the tenant bucket. Leave it out to reuse what is already uploaded |
| `tenants` | every ACTIVE or SUSPENDED tenant | Migrate only these tenants. Use it to retry one tenant or one wave |
| `canary` | the first `canary_count` tenants by id | The canary tenants |
| `canary_count` | 1 | Size of the canary wave when `canary` is not given. 0 means no canary wave |
| `wave_size` | 10 | Tenants per wave after the canary wave, from 1 to 40 |
| `failure_threshold_pct` | 0 | Failures allowed in each later wave, as a percentage of the wave, rounded down. The canary wave always allows 0 |

### Output (SUCCEEDED)

```json
{
  "version": 1, "sql_key": "migrations/v1/up.sql", "uploaded": true, "tenant_count": 5,
  "skipped": [{"tenant_id": "globex", "schema_ver": 1, "reason": "already_at_version"}],
  "waves": [
    {"wave": 0, "canary": true, "migrated": ["acme"], "failed": [], "max_failures": 0,
     "halt": false, "summary": "canary wave: 1/1 migrated to v1, 0 failed (max 0)"},
    ...
  ]
}
```

A halted run ends FAILED, with error `FailureThresholdExceeded` and the halting wave's summary
as the cause, for example: `canary wave: 0/1 migrated to v1, 1 failed (max 0): acme
(MigrationFailed). Rollout halted.`

## Steps

1. **Plan** (`mtdb-dev-migrate-plan`)
   - **Upload.** Writes `sql` to `migrations/v{n}/up.sql`. A version cannot be changed after
     upload, because some tenants may already have run the old text. Uploading the same text
     again is fine. Different text for an existing version fails the run with
     `MigrationConflict`: write the change as version n+1 instead. With no `sql`, the file must
     already exist, otherwise the run fails with `MigrationNotFound`.
     The upload is create-only (an S3 conditional write with `If-None-Match: *`). If two runs
     upload the same new version at once, exactly one write lands. The other run compares its
     SQL with the stored file, goes on only if they match, and fails with `MigrationConflict`
     if they don't. If the other write is still in flight (`409`), Plan retries
     (`UploadInProgress`).
   - **Select tenants.** Picks every tenant that is ACTIVE or SUSPENDED and whose `schema_ver`
     is exactly n-1. Other tenants go to `skipped`, each with a reason:
     - `already_at_version`: at n or past it.
     - `version_gap`: below n-1. An earlier migration is missing, and the worker would refuse.
     - `status_not_migratable`: PROVISIONING, DELETING or DELETED.
     - `not_found`: a tenant named in `tenants` that has no row.
   - **Plan waves.** Puts the canary tenants in wave 0 and splits the rest into waves of
     `wave_size`. If you name canaries with `canary` and none of them can be migrated
     (misspelled, already migrated, being deleted) while other tenants can, the run fails with
     `CanaryNotEligible` before any message is sent. Otherwise it would start with a regular
     wave, which may allow failures.
2. **One message per tenant** on `mtdb-dev-migrations-q`, with a task token. The message format
   is in [work-queues.md](work-queues.md). The owning worker (CL-11) applies `up.sql` and sets
   the file's `PRAGMA user_version` in one transaction, copies the version to
   `tenants.schema_ver`, and answers the token.
   A tenant counts as failed when:
   - the worker calls `SendTaskFailure` (bad SQL, a version gap, a timeout, the size limit, a
     tenant being deleted), or
   - no answer comes within 10 minutes. This happens with no live owner, or when the message
     went to the DLQ.

   A failed tenant does not stop its wave. The wave always finishes before it is judged.
3. **EvaluateWave** (`mtdb-dev-migrate-evaluate`) checks each tenant the worker reported as
   done:
   - The reported `schema_ver` must be at least n.
   - The tenant's `schema_ver` row is written again, forward only and never creating a row, in
     case the worker's own write was lost.
   - A tenant whose row has disappeared counts as failed.

   If more than `max_failures` tenants failed, the run fails with `FailureThresholdExceeded`.
   For the canary wave, `max_failures` is 0.

## After a halt

Halting stops new waves only. Tenants that were already migrated stay migrated, because there is
no `down.sql`. To continue:

1. Find the cause in the worker logs, for the tenants listed in the cause.
2. Fix it. Bad SQL needs a new version: its own `up.sql` that the fixed tenants can run.
3. Start the workflow again with the same version. Migrated tenants are skipped as
   `already_at_version`, so a re-run only touches tenants still at n-1. To retry only the failed
   tenants, pass `tenants`.

This is also how the migrations-dlq runbook in [work-queues.md](work-queues.md) retries a
tenant. Never redrive that DLQ in bulk.

## Limits and notes

- **Concurrency.** One wave runs at a time. All tenants of a wave run at once, up to 40. The run
  times out after 24 hours.
- **New tenants.** A tenant created after a migration starts at `schema_ver` 0. Bring it up to
  date by running each version for it in order, with `tenants`.
- **Overlapping runs.** Don't start two runs for the same version at the same time. The worker
  is idempotent, so nothing breaks, but both runs would count the same tenants.
- **Alarms.** Every failed or halted run sets off the CP-13 alarm
  `mtdb-dev-migrate-tenants-failed`. So do Lambda errors in either step
  (`mtdb-dev-migrate-plan-errors`, `mtdb-dev-migrate-evaluate-errors`).

## Permissions

| Who | What |
|---|---|
| Plan Lambda | `s3:GetObject` and `s3:PutObject` on `migrations/*` only, plus `s3:ListBucket` limited to that prefix. Read on the tenants table and its ByStatus index |
| Evaluate Lambda | `dynamodb:GetItem` and `dynamodb:UpdateItem` on the tenants table |
| State machine | `sqs:SendMessage` on `mtdb-dev-migrations-q`. Invokes the two Lambdas |
| Workers (CL-11, already in place) | Read `migrations/*`. `states:SendTaskSuccess`, `states:SendTaskFailure` and `states:SendTaskHeartbeat` |

The bucket name comes from the SSM parameter `/mtdb/dev/worker-cluster/tenant-bucket-name`,
which the worker cluster stack publishes. Deploy order is unchanged: worker cluster, then
control plane.
