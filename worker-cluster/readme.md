## Worker Cluster

The worker cluster stores each tenant's data in its own SQLite file and runs SQL against it over an HTTP API. It's defined with AWS CDK (Python) and deploys to **us-east-2** as a single stack, `WorkerClusterStack`.

| Ticket | What it adds | Code |
|---|---|---|
| CL-01 | Private network: VPC, one private subnet in one AZ, VPC endpoints | [infra/worker_cluster/network.py](infra/worker_cluster/network.py) |
| CL-02 | S3 bucket for tenant snapshots, WAL segments and migrations | [infra/worker_cluster/storage.py](infra/worker_cluster/storage.py), [storage_layout.py](infra/worker_cluster/storage_layout.py) |
| CL-03 | Worker HTTP API running as one ECS Fargate task | [service/](service/), [infra/worker_cluster/compute.py](infra/worker_cluster/compute.py) |
| Control-plane tables | Uses the control plane's `mtdb-dev-placement` and `mtdb-dev-tenants` tables (imported, not created) | [infra/worker_cluster/worker_cluster_stack.py](infra/worker_cluster/worker_cluster_stack.py), [service/app/placement.py](service/app/placement.py), [service/app/tenants.py](service/app/tenants.py) |
| Query-task guards | Lease + epoch check, ACTIVE check, `mode=rw`, authorizer, timeout/row/size limits | [service/app/main.py](service/app/main.py) |
| CL-07 | Litestream replication of each owned tenant to `gen-{epoch}`, per-tenant KMS | [service/app/replication.py](service/app/replication.py) |
| CL-13 | Point-in-time restore command, nightly restore + `integrity_check`, RPO / RTO measurement | [service/app/pitr.py](service/app/pitr.py), [service/app/verify_backups.py](service/app/verify_backups.py), [infra/worker_cluster/backup_verifier.py](infra/worker_cluster/backup_verifier.py), [scripts/rpo_probe.py](scripts/rpo_probe.py) |
| CL-10 | Graceful hand-off: `POST /tenants/{id}/drain` for moves, and a SIGTERM shutdown that stops accepting, flushes every tenant's WAL to S3 and only then releases its lease | [service/app/main.py](service/app/main.py) (`drain_tenant`, `shutdown`), [service/app/replication.py](service/app/replication.py) (`flush`), [service/tests/test_drain.py](service/tests/test_drain.py) |
| CL-06 adopt | `POST /tenants/{id}/adopt` (with `check_only`): the placement controller's failover and rebalance hand a tenant to this task at the epoch it read. Epoch-checked acquire (`409 EPOCH_MISMATCH`), restore, serve only once the new generation's first full copy is in S3 | [service/app/main.py](service/app/main.py) (`adopt_tenant`), [service/app/placement.py](service/app/placement.py) (`acquire_at`), [service/app/replication.py](service/app/replication.py) (`restorable_generation`, `has_full_copy`), [service/tests/test_adopt.py](service/tests/test_adopt.py) |
| CP-06 worker side | `DELETE /tenants/{id}`: drops a `DELETING` tenant's lease, replication and files, so the control plane's delete workflow can finish. `POST /tenants/{id}` and `adopt` refuse `DELETING`/`DELETED` tenants | [service/app/main.py](service/app/main.py) (`delete_tenant`), [service/tests/test_delete.py](service/tests/test_delete.py) |
| CL-11 | Migration worker: consumes `mtdb-dev-migrations-q`, applies `up.sql` and the version bump in one transaction, copies it to `schema_ver`, answers CP-11's task token | [service/app/migrations.py](service/app/migrations.py), [service/app/main.py](service/app/main.py) (`run_migration`, `dispatch_migration`), [service/tests/test_migrations.py](service/tests/test_migrations.py) |
| CL-14 | Per-tenant metrics (latency, errors, DB size, replication lag, lease age), X-Ray traces of router → worker, CloudWatch dashboard | [service/app/metrics.py](service/app/metrics.py), [service/app/tracing.py](service/app/tracing.py), [infra/worker_cluster/tracing.py](infra/worker_cluster/tracing.py), [infra/worker_cluster/dashboard.py](infra/worker_cluster/dashboard.py) |

### Layout

```
worker-cluster/
├── infra/                      CDK app
└── service/                    worker API (FastAPI), built into the 
```

### Architecture

- **Network** The VPC has no internet gateway and no NAT. Resources inside it reach AWS services only through VPC endpoints:
  - Gateway endpoints (free): S3 and DynamoDB. S3 is also needed for image pulls, because ECR stores image layers in S3.
  - Interface endpoints: ECR API, ECR Docker registry, CloudWatch Logs, X-Ray (CL-14), and SQS and Step Functions (CL-11). Each interface endpoint costs about $7/month.
- **Storage** A private bucket encrypted with the AWS managed key (`aws/s3`), which only accepts HTTPS requests. Keys are laid out like this:
  ```
  tenants/{tenant_id}/gen-{epoch}/ltx/...   (written by Litestream, see Replication)
  migrations/v{n}/
  ```
  A lifecycle rule deletes objects tagged `generation-state=retired` after 30 days.
- **Worker service (CL-03).** One Fargate task (0.25 vCPU, 512 MiB) in the private subnet, with no public IP. Port 8080 accepts traffic only from inside the VPC. The task role can read and write `tenants/*` and can only read `migrations/*`. Logs go to CloudWatch and are kept for one week.

### Control-plane tables

Each query task needs to know whether it owns a tenant and whether the tenant is active. The control plane's tables record this. They're defined in `controller/infra/control_plane/` and documented in [docs/interfaces/tenants-table.md](../docs/interfaces/tenants-table.md) and `placement-table.md`. This stack imports them by name (`mtdb-dev-tenants`, `mtdb-dev-placement`) and never creates or deletes them. The deployed task reaches them through the DynamoDB gateway endpoint.

**Deploy order:** this stack first, then the control plane stack. This stack publishes `/mtdb/dev/worker-cluster/{vpc-id,private-subnet-id,cluster-name,service-name}` in SSM, and the control plane reads them at deploy time.

`tenants` (`GetItem`, plus `UpdateItem` limited by IAM to `schema_ver` and `updated_at`): `status` for the ACTIVE guard, `kms_key_arn` for backups, and `schema_ver`, which the worker sets after a migration (CL-11). Client: [service/app/tenants.py](service/app/tenants.py).

`placement` (`GetItem` and `UpdateItem`):

| Attribute | Type | Meaning |
|---|---|---|
| `tenant_id` | S | Partition key |
| `owner_task` | S | Owning task's ID; absent when nobody owns the tenant |
| `epoch` | N | +1 on every acquire; never reset. Matches `gen-{epoch}` in S3 |
| `lease_until` | N | Lease expiry, Unix time in milliseconds |
| `owner_addr` | S | Owner's `ip:port`, used by the router |

Worker code goes through `get_placement_client()` in [service/app/placement.py](service/app/placement.py), which provides:

- `acquire(tenant, task)`: succeeds only if nobody owns the tenant or the lease has expired. Increments the epoch.
- `renew(lease)`: succeeds only if the owner and epoch are unchanged and the lease hasn't expired.
- `release(lease)`: clears the owner but keeps the epoch.
- `holds(lease)`: the per-request guard.

All of these use conditional writes, so two tasks can never both own a tenant.

Nothing in the worker code names a table or attribute directly. If the control plane renames an attribute, set `PLACEMENT_*_ATTR` or `TENANTS_*_ATTR` in the container environment in [compute.py](infra/worker_cluster/compute.py).

### Replication (Litestream)

The worker copies every tenant it owns to S3 continuously with [Litestream](https://litestream.io) v0.5.18. Changes are pushed about once a second to `s3://<tenant bucket>/tenants/{id}/gen-{epoch}/`. Code: [service/app/replication.py](service/app/replication.py).

#### Dynamic configuration: how it works

**The problem.** Tenants are added and removed while the task is running, and each tenant needs its own S3 path (its `gen-{epoch}`) and possibly its own KMS key. Litestream reads its config file once at startup and can't reload it. Its directory-watch mode (`dir:` + `watch: true`) does pick up new files, but it uses **one** replica path and **one** KMS key for the whole directory, so it can't do per-tenant paths or keys.

**The approach: one Litestream process per tenant, managed by the worker.** Each process is a child of the worker in the same container, not a separate sidecar container.

| Event | What the worker does |
|---|---|
| Tenant created on this task (`POST /tenants/{id}`) | Writes `/data/litestream/{id}.yml` and starts `litestream replicate -config /data/litestream/{id}.yml` |
| Lease lost (failed renew, takeover, or found expired by a request) | Sends SIGTERM to that tenant's process **right away** and deletes its config. The process is reaped later; the request isn't held up |
| Epoch changes | Stops the old process and starts a new one pointed at the new `gen-{epoch}` |
| Every heartbeat (10 s) | Reconciles: starts processes for held leases that have none (or whose process crashed), stops processes for tenants no longer held, and kills processes that ignored SIGTERM for 35 s. A tenant being drained is left alone |
| Drain (`POST /tenants/{id}/drain`, CL-10) | Refuses the tenant's statements, waits for the running one, then **flushes**: SIGTERM to its process and a wait (up to 35 s) for Litestream's final sync, which counts only if it exits 0. Then releases the lease. See [Drain and shutdown](#drain-and-shutdown-cl-10) |
| Task shutdown (CL-10) | The same flush for every tenant at once. The heartbeat keeps renewing during it, so no lease can expire before its final sync is in S3. Then leases are released. The container's stop timeout is 60 s to allow for this |

Each per-tenant config file looks like this (JSON, which is valid YAML):

```json
{"dbs": [{"path": "/data/tenants/acme.db",
          "replica": {"type": "s3", "bucket": "<tenant bucket>", "path": "tenants/acme/gen-3",
                      "region": "us-east-2", "sync-interval": "1s",
                      "sse-kms-key-id": "<key, if any>"}}]}
```

**Why one process per tenant.** It's the only setup that gives each tenant its own path and key without restarting replication for *every* tenant whenever one changes. Stopping one process is also the most direct way to make a stale owner stop writing to S3. The cost is one process per tenant, so how many tenants fit in a 512 MiB task still needs to be measured.

**Fencing.** Each owner writes only under its own `gen-{epoch}`. If an old owner's process hasn't exited yet, its last writes go to the old generation and can never mix with the new owner's.

#### Encryption keys (per-tenant KMS)

The worker picks each tenant's key in this order:

1. The tenant's own key: the `kms_key_arn` attribute on its `tenants` item (the attribute name can be changed with `TENANTS_KMS_KEY_ATTR`).
2. A default key: `LITESTREAM_DEFAULT_KMS_KEY_ID` in the container environment.
3. Neither: the bucket's default encryption (the AWS managed `aws/s3` key).

The control plane's provision workflow (CP-05) creates one key per tenant, tagged `mtdb:tenant_id`, and saves it as `kms_key_arn` **before** it calls `POST /tenants/{id}`, so replication starts with the right key. The task role (`TenantBackupKeys` in [compute.py](infra/worker_cluster/compute.py)) has `kms:GenerateDataKey` and `kms:Decrypt` on keys with that tag, and only through S3 (`kms:ViaService`). No KMS VPC endpoint is needed, because S3 calls KMS on the worker's behalf. A `LITESTREAM_DEFAULT_KMS_KEY_ID` key must carry the same tag, or it needs its own grant.

The key is read once, when a tenant's replicator starts. A key change on the tenants row takes effect the next time replication restarts (new epoch, crash, or task restart).

#### What other components can rely on

- **Call order.** Write `kms_key_arn` first, then `POST /tenants/{id}`. The worker takes the lease, creates the file, and starts replicating at once. Mark the tenant ACTIVE afterwards.
- **Where a tenant's backup is.** `s3://<TenantBucketName>/tenants/{id}/gen-{epoch}/`, where `epoch` is the epoch of the lease the owner held. Each epoch gets its own prefix, so a tenant's most recent data is in its highest `gen-*`. Litestream's own layout (LTX files) sits under it; read it with `litestream restore`, not by hand.
- **Losing a tenant stops its uploads.** When this task loses a lease, it sends SIGTERM to that tenant's Litestream at once. A stale owner can only ever write to its own, older `gen-{epoch}`.
- **Clean shutdown and drain lose nothing; a crash can lose about 1 s.** On SIGTERM or a drain the worker stops accepting writes and waits for the final sync before releasing leases (CL-10). If the task is killed outright, writes from the last sync interval are lost, and the leases are only freed when they expire (30 s).
- **A new owner restores before it serves.** `POST /tenants/{id}` restores the newest earlier generation; `adopt` (CL-06) restores `gen-{from_epoch}` and serves only once its own generation has a full copy in S3. See [Adopt](#adopt-cl-06).
- **Not built yet:** tagging old generations `generation-state=retired`.

#### Settings

| Env var | Default | Meaning |
|---|---|---|
| `TENANT_BUCKET_NAME` | set by CDK | Bucket to replicate to. **If unset, replication is off** (for example under `docker compose`) |
| `TENANT_BUCKET_REGION` | set by CDK | Bucket region |
| `LITESTREAM_SYNC_INTERVAL` | `1s` | How often changes are pushed |
| `LITESTREAM_DEFAULT_KMS_KEY_ID` | unset | Fallback KMS key |
| `LITESTREAM_CONFIG_DIR` | `/data/litestream` | Where per-tenant config files are written |

Litestream's retention deletes old files, so the task role has `s3:DeleteObject` on `tenants/*`.

### Backup checks and restores (CL-13)

**Point-in-time restore.** Restores one tenant's backup into a local file and never touches the live tenant. It runs in the worker image, which has `litestream`, using your AWS credentials. Run from the repo root:

```
make cluster-pitr BUCKET=<TenantBucketName> TENANT=acme LIST=1                  # generations + time spans
make cluster-pitr BUCKET=<TenantBucketName> TENANT=acme                         # latest -> ./acme-restored.db
make cluster-pitr BUCKET=<TenantBucketName> TENANT=acme AT=2026-12-14T15:04:05Z  # as of that time (UTC)
```

With `AT`, it uses the newest generation that had started by then. How far back it can go depends on how much history Litestream keeps in that generation. Asking for an earlier time fails rather than guessing.

**Nightly check.** At 07:00 UTC an EventBridge rule runs a one-off Fargate task in the worker subnet (`python -m app.verify_backups`). For a random sample of 5 tenants (`VERIFY_SAMPLE_SIZE`), plus any listed in `VERIFY_ALWAYS`, it restores the newest generation and runs the full `PRAGMA integrity_check`. Each tenant produces one CloudWatch metrics line (Embedded Metric Format, namespace `mtdb/backups`, no new VPC endpoint needed):

| Metric | Meaning |
|---|---|
| `VerifyFailed` | 1 if the restore or `integrity_check` failed. The alarm fires on any |
| `RestoreSeconds` | Restore time: the restore part of RTO |
| `DatabaseBytes` | Size of the restored database |
| `BackupAgeSeconds` | Time since the generation was last uploaded to. High means the tenant is idle or replication stopped |

To run it now, use the command in the stack output `RunBackupVerifier`. Results are in the `verify` log stream; query by `tenant_id` in Logs Insights. The task can only read the bucket and decrypt through S3.

**RPO.** RPO is the time from an acknowledged write to its upload to S3: that's what a crashed worker loses. `make cluster-rpo BUCKET=<TenantBucketName> TENANT=acme` writes 30 rows through the edge API (SDK login in `MTDS_API_URL` / `MTDS_USERNAME` / `MTDS_PASSWORD`) and times each one's upload. Use a tenant nobody else writes to. A clean shutdown loses nothing, because the worker waits for Litestream's final sync.

**RTO.** RTO is the time from losing a task to serving its tenant again: lease expiry (30 s after a crash, 0 after a clean shutdown) + reassignment + restore. Reassignment is manual until CP-07 exists. Measure the restore with the nightly check's `RestoreSeconds` or the worker log (`restoring` → `restored`).

**Measured** (fill in after running; tenant sizes from `DatabaseBytes`):

| What | Result | How | Date |
|---|---|---|---|
| RPO p50 / p95 / max | | `make cluster-rpo` | |
| Restore time, small tenant | | Nightly check `RestoreSeconds` | |
| Restore time, 100 MiB tenant | | Nightly check `RestoreSeconds` | |
| RTO after a clean shutdown | | Runbook Test 3: stop to first successful query | |

### Observability (CL-14)

**Where to look.** The stack output `DashboardUrl` opens the `<stack>-tenants` CloudWatch dashboard, with one line per tenant on every graph. For traces, open the X-Ray console's **Trace Map** or **Traces** and filter with `annotation.tenant_id = "acme"`.

**Metrics.** The worker and router print [Embedded Metric Format](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch_Embedded_Metric_Format.html) lines to their logs, and CloudWatch turns those lines into metrics. Because of that, the VPC doesn't need a CloudWatch monitoring endpoint. The lines can also be queried in Logs Insights. Every metric has the dimension `TenantId`. Code: [service/app/metrics.py](service/app/metrics.py).

| Namespace | Metric | When | Meaning |
|---|---|---|---|
| `mtdb/router` | `LatencyMs` | Every request | Time spent in the router, including placement lookup, retries and the worker. This is the latency clients see, minus the edge |
| `mtdb/router` | `Requests`, `Errors`, `ClientErrors` | Every request | Count of requests; `Errors` counts 5xx responses and `ClientErrors` counts 4xx. Error rate = `Errors / Requests` |
| `mtdb/worker` | `LatencyMs`, `Requests`, `Errors`, `ClientErrors` | Every request | The same, inside the worker (guards + SQLite) |
| `mtdb/worker` | `DatabaseBytes` | Every heartbeat (10 s) | Size of `{id}.db` plus `-wal` and `-shm` |
| `mtdb/worker` | `ReplicationLagSeconds` | Every heartbeat | How long the newest write has waited for an upload to `gen-{epoch}`; 0 once one at or after it exists. S3 times are whole seconds, so it reads 0 for anything under about a second |
| `mtdb/worker` | `LeaseAgeSeconds` | Every heartbeat | Time since this task took the tenant. Resets on takeover |
| `mtdb/worker` | `LeaseRemainingSeconds` | Every heartbeat | Time until `lease_until`. Normally 20–30 s; nearing 0 means renewals are failing |

Request metrics are only emitted for valid tenant IDs, so arbitrary input never becomes a dimension. Set `METRICS_ENABLED=0` to turn them off.

**Traces.** Each request becomes an X-Ray segment: `tenant-router` in the router and `tenant-worker` in the worker. The router continues the ALB's `X-Amzn-Trace-Id`. Its call to the worker is a remote subsegment, and it passes the trace header on, so one trace shows router → worker, and the trace map links the two services. Because botocore is patched, the DynamoDB placement and tenants reads show up as subsegments. Each segment is annotated with `tenant_id`, and every request is recorded (no sampling) because the service is demo-sized. Code: [service/app/tracing.py](service/app/tracing.py).

Segments go over UDP to an X-Ray daemon sidecar in the same task (`127.0.0.1:2000`). The daemon sends them on through the X-Ray VPC endpoint. The daemon's image is rebuilt from [infra/xray-daemon/Dockerfile](infra/xray-daemon/Dockerfile) as a CDK asset, because the tasks have no internet access and can't pull it from public ECR. The sidecar isn't essential, so if it dies only the traces are lost. Tracing is on only when `XRAY_ENABLED=1`, which CDK sets. Under `docker compose` and in tests it's a no-op.

**Cost.** The X-Ray interface endpoint is about $7/month. Traces and EMF metrics are a few cents a day at demo traffic, but each tenant adds custom metrics (about 11 per tenant).

### Worker API

| Method | Path | Body | Result |
|---|---|---|---|
| `GET` | `/health` | | `{"status": "ok", "task_id": "..."}` |
| `POST` | `/tenants/{id}` | | Called by the control plane's provision workflow (CP-05). Takes the tenant's lease, creates `{id}.db` in WAL mode and starts replicating it. Doesn't write the tenants row: the tenant can't run SQL until the control plane marks it `ACTIVE`. Returns `201` with `owner_task`, `owner_addr` and `epoch` |
| `POST` | `/tenants/{id}/execute` | `{"sql": "...", "params": [...] or {...}}` | `{"columns": [...], "rows": [...], "rowcount": n}` |
| `DELETE` | `/tenants/{id}` | | Called by the control plane's delete workflow (CP-06) on the owner and every running task, once the tenant is `DELETING`. Stops Litestream, releases the lease, removes the files. `200 {"tenant_id", "released", "removed"}`; idempotent. See [Delete](#delete-cp-06) |
| `POST` | `/tenants/{id}/adopt` | `{"from_epoch": e}` or `{"from_epoch": e, "check_only": true}` | Called by the placement controller's failover (CP-08) and rebalance (CP-07). Takes the tenant over at epoch `e`, restores it, and answers `200 {"tenant_id", "epoch": e+1, "owner_task", "owner_addr", "restored_from"}` once it's served. With `check_only`, only reports on a lease this task already holds. See [Adopt](#adopt-cl-06) |
| `POST` | `/tenants/{id}/migrate` | `{"version": n, "sql_key": "migrations/v{n}/up.sql", "task_token"?}` | Internal (CL-11): another task's queue consumer forwards a migration job here, to the owner. `200 {"tenant_id", "version", "outcome", "schema_ver"}` means the job is finished, so the message can be deleted. `outcome` is `applied`, `already_applied`, `failed` (reported to CP-11) or `abandoned` (CP-11 had stopped waiting, so nothing was applied). Any other answer means retry |
| `POST` | `/tenants/{id}/drain` | `{"epoch": e}` | Called by the placement controller's move (CP-07). Stops serving the tenant, flushes it to `gen-{e}` and releases the lease, keeping the epoch. `200 {"tenant_id", "epoch", "released": true}`. Any other answer means this task still owns the tenant |

Errors use the edge format, `{"error": {"code": "WRONG_OWNER", "message": "...", "request_id": "..."}}`. The router passes them through unchanged, except `WRONG_OWNER`, which it retries itself.

**Guards on every `/execute` request**, in this order:

1. **Validated tenant ID.** It must match `[A-Za-z0-9_-]{1,64}`, and the file path is built only from it.
2. **Lease + epoch.** This task must hold the tenant's lease at the current epoch. The lease is checked three times:
   - locally first, against the task's own copy of `lease_until` minus a 2 s margin for clock differences, with no network call;
   - then with a strongly consistent read of `placement`;
   - and again after the request takes the tenant lock.

   **Heartbeat:** a background thread renews held leases every 10 s, and each lease lasts 30 s. Each renewal is a conditional write on owner + epoch. If it fails, the lease is dropped at once and the tenant gets `409` from then on. If DynamoDB can't be reached, the task keeps the lease while it's still valid and gives it up once it expires. Leases are released on shutdown, after the flush (CL-10).
3. **ACTIVE.** The tenant's status in `tenants` must be `ACTIVE`.
4. **`mode=rw` open.** SQLite opens the file read-write and never creates it, so a missing file is an error rather than a new, empty database.
5. **Authorizer.** It denies `ATTACH`/`DETACH`, `load_extension`, and every `PRAGMA` except read-only introspection (`table_info`, `table_xinfo`, `table_list`, `index_list`, `index_info`, `index_xinfo`, `foreign_key_list`). No databases can be attached at all, which also blocks `VACUUM INTO`.
6. **Limits.** These can be set with environment variables:

   | Limit | Env var | Default |
   |---|---|---|
   | Statement timeout | `STATEMENT_TIMEOUT_SECONDS` | 5 |
   | Rows returned | `MAX_ROWS` | 1000 |
   | Database size | `MAX_DB_BYTES` | 100 MiB |
   | SQL length | (constant) | 100,000 characters |

| Status | `code` | Meaning |
|---|---|---|
| 400 | `INVALID_TENANT_ID` | Tenant ID fails the allowlist |
| 400 | `SQL_ERROR` | SQLite error, denied by the authorizer, or more than one statement |
| 400 | `ROW_LIMIT` | Result has more than `MAX_ROWS` rows; add a `LIMIT` |
| 403 | `TENANT_NOT_ACTIVE` | Tenant is still provisioning, suspended, or not in `tenants` |
| 404 | `TENANT_NOT_FOUND` | This task owns the tenant but has no file for it |
| 408 | `STATEMENT_TIMEOUT` | Statement ran longer than the timeout and was rolled back |
| 409 | `WRONG_OWNER` | This task doesn't hold the tenant's lease at the current epoch. The router should look up the owner again and retry |
| 409 | `TENANT_EXISTS` | `POST /tenants/{id}` for a tenant this task already has |
| 403 | `TENANT_NOT_ACTIVE` | Also: `POST /tenants/{id}` or `adopt` for a tenant that is `DELETING` or `DELETED` |
| 409 | `TENANT_NOT_DELETING` | `DELETE` for a tenant whose status isn't `DELETING` or `DELETED` (or that has no row). Nothing was changed |
| 503 | `TENANTS_UNAVAILABLE` | `DELETE` or `POST /tenants/{id}` couldn't read the tenants table. Retry |
| 409 | `EPOCH_MISMATCH` | `adopt`: the lease is free but at another epoch than `from_epoch`. Nothing was taken. The body also has `"epoch": <current>` at the top level |
| 409 | `TENANT_RESTORING` | `drain` of a tenant an `adopt` is still restoring |
| 500 | `ADOPT_FAILED` | `adopt` failed after taking the lease (restore failed, or no full copy appeared). The lease was released |
| 503 | `TENANT_RESTORING` | `adopt` (also `check_only`) while this task's restore of the tenant is still running: it holds the lease but isn't serving yet. `DELETE` answers the same then; retry |
| 409 | `DRAIN_IN_PROGRESS` | `drain` while a drain of the same tenant is running |
| 400 | `INVALID_MIGRATION` | `migrate` body is invalid (`sql_key` must be under `migrations/`) |
| 503 | `MIGRATION_RETRY` | `migrate` couldn't finish for now (Step Functions, S3 or DynamoDB unreachable, or the tenant still `PROVISIONING`). Retry |
| 503 | `MIGRATIONS_UNAVAILABLE` | `migrate` on a task with no bucket configured (local `docker compose`) |
| 503 | `FLUSH_FAILED` | `drain`: the final sync to S3 didn't finish. The lease is kept and the tenant served again |
| 413 | `DB_SIZE_LIMIT` | The write would make the database larger than `MAX_DB_BYTES` |
| 503 | `PLACEMENT_UNAVAILABLE` | DynamoDB can't be reached, so ownership can't be confirmed. Safe to retry |

`drain` uses `WRONG_OWNER` when this task doesn't hold the lease at the given epoch (including a repeated drain), and `PLACEMENT_UNAVAILABLE` when it couldn't confirm or release the lease.

Other rules:

- **One statement per request.** Each request commits on its own (autocommit).
- **Single writer per tenant.** An in-memory lock per tenant means only one statement touches a file at a time. This only works with exactly one server process. The Dockerfile runs `uvicorn --workers 1`, and the service never runs two tasks at once. Don't change either without replacing the locks.

### Drain and shutdown (CL-10)

A task gives tenants up on purpose in two cases: a **move** (the controller calls `drain` on one tenant) and a **shutdown** (ECS sends SIGTERM, for a deploy, scale-in or `StopTask`). Both follow the same steps:

1. **Stop accepting.** New statements for the tenant get `409 WRONG_OWNER`, so the router looks up the owner again. On SIGTERM, uvicorn also stops listening and gives in-flight requests up to 5 s (`--timeout-graceful-shutdown`).
2. **Wait for the running statement.** The flush starts only once the tenant lock is free, so no write can commit after the final sync.
3. **Flush.** Litestream gets SIGTERM, uploads the rest of the WAL to `gen-{epoch}` and exits. The worker waits up to 35 s and counts the flush only if Litestream exits 0. A crashed replicator is restarted first, so it uploads what it missed. The heartbeat keeps renewing the lease the whole time, so another task can't take the tenant (and restore without the last writes) before the sync is done.
4. **Release** the lease. The epoch stays, so the next owner acquires `e+1` and restores from `gen-{e}`.

If the flush or the release fails, the two cases differ:

| | Drain | Shutdown |
|---|---|---|
| Flush fails | `503 FLUSH_FAILED`: the lease is kept, replication restarts, and the tenant is served again. The controller rolls the move back | Released anyway, logged at ERROR (`final sync failed`). The local file goes with the task, so keeping the lease would only delay the takeover |
| Release fails | `503 PLACEMENT_UNAVAILABLE`, same as above: still the owner | Logged; the lease expires on its own within 30 s |

A drained task keeps the tenant's local file until the tenant is assigned to it again. An `adopt` back onto it (a rolled-back move) restores from S3 anyway, which after a drain holds everything.

**Time budget on SIGTERM** (stop timeout 60 s): up to 5 s for in-flight requests, up to 6 s for a statement still running, and up to 35 s for the flush.

**How it's tested.** [tests/test_drain.py](service/tests/test_drain.py) runs real replicator processes, using a fake Litestream ([tests/fake_litestream.py](service/tests/fake_litestream.py)) that uploads only at startup and on SIGTERM. Writer threads insert rows through the API while a drain or a shutdown happens. Afterwards the uploaded copy must contain exactly the acknowledged rows, and every write after the drain must have been refused with `WRONG_OWNER`. A control test kills the replicator instead, and shows that the same setup does lose writes.

### Delete (CP-06)

Deleting a tenant is a control-plane workflow (`mtdb-dev-delete-tenant`, [delete-workflow.md](../docs/interfaces/delete-workflow.md)). It marks the tenant `DELETING`, asks every worker to drop it, then deletes its S3 backups, schedules its KMS key for deletion, and marks it `DELETED`. The worker's part is `DELETE /tenants/{id}`. The workflow refuses to delete any backups until the tenant's **owner** answers it with `200`, so that no replicator can upload into the prefix after it's emptied.

#### What `DELETE /tenants/{id}` does

1. **Checks the status.** Only `DELETING` or `DELETED` tenants are dropped. Anything else, including no row, is `409 TENANT_NOT_DELETING` and nothing changes, so a mistaken call can never wipe a live tenant. If the tenants table can't be read: `503`.
2. **Takes the tenant lock**, so a running statement, migration or drain finishes first.
3. **Stops renewing the lease and stops Litestream**, without a final sync: the backups are about to be deleted.
4. **Releases the lease** in `placement`. The epoch stays (epochs must never go back). If another task holds it, that's left alone.
5. **Removes** `{id}.db`, `-wal`, `-shm` and Litestream's local `.{id}.db-litestream` directory.
6. **Answers** `200 {"tenant_id", "released", "removed"}`: `released` says whether this task gave up a lease, `removed` whether it deleted any files.

It is **idempotent**. A task that has nothing for the tenant (never had it, or already dropped it) answers `200` with both `false`, so the workflow can safely retry and ask every task.

| Answer | Meaning | What the workflow does |
|---|---|---|
| `200` | Dropped (or nothing to drop) | Carries on to deleting backups |
| `409 TENANT_NOT_DELETING` | The tenant isn't `DELETING`/`DELETED` here | Fails the run (`TenantNotDeleting`): the row and the worker disagree, a person should look |
| `503 TENANT_RESTORING` | An `adopt` is restoring the tenant on this task right now | From the owner: retries (5, 10, 20, 40 s) |
| `503 PLACEMENT_UNAVAILABLE` | Files removed and Litestream stopped, but the lease release couldn't be written. The lease isn't renewed, so it lapses within 30 s | From the owner: retries; the retry answers `200` |
| `503 TENANTS_UNAVAILABLE` | Couldn't read the tenant's status; nothing changed | From the owner: retries |

**Nothing takes the tenant back on.** `POST /tenants/{id}` (provisioning) and `adopt` (failover, rebalance) now answer `403 TENANT_NOT_ACTIVE` for a `DELETING` or `DELETED` tenant. Both check under the tenant lock, the same lock `DELETE` takes. So a provision that was still running when the delete started either finishes first and is then dropped by `DELETE`, or runs second and sees `DELETING`. Either way, no lease or file survives. The heartbeat needs no change for this: it only renews leases the task holds, and after `DELETE` it holds none. A `DELETING` tenant whose workflow hasn't reached the worker yet keeps its lease on purpose, because its owner must still be there to answer.

#### How to use it

**Delete a tenant.** You never call the worker directly. Delete through the admin API, as an admin, and the workflow calls every worker:

```sh
curl -s -X DELETE "${API}v1/admin/tenants/<tenant>" -H "Authorization: Bearer $TOKEN"   # 202, DELETING
```

Then watch the run, with `SM` and the helpers from the runbook's section 8:

```sh
aws stepfunctions describe-execution --query '[status,error]' \
  --execution-arn $(aws stepfunctions list-executions --state-machine-arn $SM:mtdb-dev-delete-tenant \
     --max-items 1 --query 'executions[0].executionArn' --output text)
# ["SUCCEEDED", null]: the tenant is DELETED, tenants/<tenant>/ is empty, the key is PendingDeletion
```

**Finish tenants that got stuck in `DELETING`** before this endpoint existed (their runs failed with `WorkerDeleteUnsupported`):

1. Deploy the worker cluster stack, so the running tasks have this endpoint.
2. Send the admin `DELETE` once more for each stuck tenant. The API starts the next attempt (`-r1`, ...), and it picks up where the failed run stopped.
3. Don't loop: each tenant has 5 attempts in total, then the API answers `500 WORKFLOW_FAILED`.

**After every worker has this endpoint**, deploy the control plane with `-c requireWorkerDelete=true`. Then a task that isn't the owner but lacks the endpoint fails the run too, instead of keeping a stale file.

**What to check in the worker logs:** `deleted <tenant> here (released=..., removed=...)`, one line per task.

**Calling it by hand** (debugging only; the API only accepts calls from inside the VPC, so from a task or a Lambda in it):

```sh
curl -s -X DELETE http://<worker ip>:8080/tenants/<tenant>
```

This is refused with `409` unless the tenant is already `DELETING`. It never deletes backups, the key or the tenants row; only the workflow does that.

### Adopt (CL-06)

The placement controller moves tenants between tasks: **failover** when a task stops (CP-08), and **rebalance** when tasks are uneven (CP-07, after a `drain` on the old owner). In both, it reads the tenant's current epoch `e` and calls `POST /tenants/{id}/adopt {"from_epoch": e}` on the new owner. Contract: [placement-controller.md](../docs/interfaces/placement-controller.md).

1. **Already the owner and serving:** `200` with the current lease, without a second restore. Adopt is idempotent; the controller's rollback relies on that. If this task's restore is still running: `503 TENANT_RESTORING`.
2. **Acquire, only at epoch `e`.** One conditional write: (no owner OR lease expired) AND `epoch = e`, then the epoch becomes `e+1`. A live lease on another task is `409 WRONG_OWNER`. A free lease at another epoch is `409 EPOCH_MISMATCH` with the current epoch in the body. Never acquiring on a free lease alone matters: if another task took and released the tenant after the controller read `e`, restoring `gen-{e}` would drop everything written under the newer epoch.
3. **Restore** `gen-{e}`, or, if it has no full copy, the newest earlier generation that has one. A generation without a full copy was never served (step 4), so skipping it loses nothing. If the tenant has no backup at all, it starts empty. If generations exist but none can be restored, the adopt fails rather than serve an empty database.
4. **Replicate to `gen-{e+1}`, and serve only once its first full copy is in S3** (waits up to `ADOPT_FULL_COPY_TIMEOUT_SECONDS`).
5. `200 {"tenant_id", "epoch": e+1, "owner_task", "owner_addr", "restored_from"}`.

**While it restores**, the tenant's statements and migrations get `409 WRONG_OWNER` (the router retries, then answers `503 TENANT_UNAVAILABLE`), a repeat `adopt` or `check_only` gets `503`, and a `drain` gets `409 TENANT_RESTORING`. The heartbeat keeps renewing the lease, because a restore can take longer than a lease lasts.

**Failures.** Anything that goes wrong after the acquire releases the lease and answers `500 ADOPT_FAILED`, never `503`. The controller reads any `503` as "still restoring, holds the lease" and would wait for it instead of rolling back or trying the next task. A call that outlives the controller's 120 s timeout keeps running and still ends with the tenant either served or released.

**`check_only`** never acquires, restores or releases anything. `200` with the lease if this task holds it and serves the tenant, `503` while its restore runs, `409 WRONG_OWNER` if it doesn't hold a live lease. The controller probes a target this way after its first adopt, so a target whose restore failed is never made to restore again.

**What "full copy" means.** Litestream v0.5 stores a generation in S3 as `gen-{e}/<level as 4 hex digits>/<first TXID>-<last TXID>.ltx`, with snapshots at level `0009`. A file whose first TXID is 1 holds every page of the database. Litestream writes one on its first upload of a database and with every snapshot (it takes one at startup), and a restore can start from one. So "has a full copy" means some file in the generation starts at TXID `0000000000000001`. This comes from reading the Litestream v0.5.18 source; the tests use a fake Litestream.

| Env var | Default | Meaning |
|---|---|---|
| `ADOPT_FULL_COPY_TIMEOUT_SECONDS` | `60` | How long an adopt waits for its new generation's first full copy before failing |

### Migrations (CL-11)

CP-11 uploads `migrations/v{n}/up.sql` and sends one message per tenant to `mtdb-dev-migrations-q` (format in [work-queues.md](../docs/interfaces/work-queues.md)). Every worker task long-polls the queue, one message at a time.

**Who runs a job.** Any task can receive any message. If the receiving task holds the tenant's lease, it runs the job itself. Otherwise it forwards the job to the owner's `POST /tenants/{id}/migrate` (`owner_addr` in `placement`) and deletes the message on `200`. The forward is the option the CP-10 contract recommends, so a message isn't sent back to the queue just because the wrong task got it, and the DLQ only holds jobs that really failed. If the tenant has no live owner (it's moving or orphaned), the message is left on the queue and retried.

**On the owner**, in this order:

1. Lease check (`409 WRONG_OWNER` → retry), then the tenant's status.
2. If there's a `task_token`: `SendTaskHeartbeat`. If CP-11 has stopped waiting (`TaskTimedOut`, `InvalidToken`), apply nothing and delete the message (outcome `abandoned`).
3. Status: `ACTIVE` and `SUSPENDED` are migrated. `PROVISIONING` is retried later. `DELETING`, `DELETED` or no row is a permanent failure.
4. Fetch `up.sql` from S3 (up to 1 MiB).
5. Under the tenant lock, in **one SQLite transaction**: check the file's `PRAGMA user_version`, run `up.sql`, and set `user_version = n`. Statements for the tenant wait meanwhile.
6. Copy the version to `schema_ver` in `tenants` (conditional: forward only, never creates a row).
7. `SendTaskSuccess` with `{"tenant_id", "schema_ver"}`, then delete the message.

**The version lives in the database file.** `PRAGMA user_version` is set in the same transaction as `up.sql`, so the schema and its version can't disagree. It also travels with the file into S3 backups and restores. `tenants.schema_ver` is a copy. If writing it (or the callback) fails, the message comes back. The file then already says `n`, so the redelivery only repeats the copy and the callback.

| `user_version` when the job runs | Result |
|---|---|
| `n - 1` | Applied → `SendTaskSuccess` |
| `n` or more | Nothing to do (a redelivery) → `SendTaskSuccess` again |
| below `n - 1` | Never skips a version → `SendTaskFailure` |

**Permanent failures** are reported at once with `SendTaskFailure` (error `MigrationFailed`, cause = the reason) and the message is deleted. Permanent failures include: SQL errors, a version gap, a missing `up.sql`, running longer than `MIGRATION_TIMEOUT_SECONDS`, growing past `MAX_DB_BYTES`, or a deleted tenant. Any failure rolls the whole transaction back. Everything else (an unreachable service, no owner, the tenant moving) leaves the message on the queue, and after 5 receives SQS moves it to the DLQ.

**What `up.sql` may contain.** It may contain any number of statements, including `SAVEPOINT`. It may not contain `BEGIN`/`COMMIT`/`ROLLBACK` (they would end the migration's transaction), `ATTACH`, `load_extension`, or any `PRAGMA` except read-only introspection. That rules out `PRAGMA user_version`, which only the worker sets. `VACUUM` can't run inside a transaction either.

**Drain and shutdown.** If a drain or a SIGTERM starts while `up.sql` is running, the migration is interrupted and rolled back, and the job is retried on the next owner. It never commits after the final sync (CL-10).

**Visibility timeout.** A migration is capped at 120 s, and a forwarded call times out at 200 s. Both are inside the queue's 5-minute visibility timeout, so the worker never needs to extend it.

| Env var | Default | Meaning |
|---|---|---|
| `MIGRATIONS_QUEUE_URL` | set by CDK | Queue to consume. **If unset, the task doesn't consume** (`docker compose`) |
| `MIGRATION_TIMEOUT_SECONDS` | `120` | Longest `up.sql` run; longer is a permanent failure |

The SQS and Step Functions clients take their region from the queue URL (`https://sqs.{region}.amazonaws.com/...`), then `AWS_REGION`, `AWS_DEFAULT_REGION`, then the bucket's region. The CDK doesn't set `AWS_REGION` for the worker container. If migrations can't be set up for any reason, the task logs `migrations are OFF` at ERROR and keeps serving queries, so a migrations problem never stops the worker from starting.

### Setup

Run from the repo root. The root [requirements.txt](../requirements.txt) installs the CDK libraries, the test tools and the service's runtime dependencies.

```
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

You also need Docker (for `cdk deploy` and local runs), the AWS CDK CLI (`npm install -g aws-cdk`), and AWS credentials for the target account.

### Tests

```
cd worker-cluster/service && pytest   # API tests
cd worker-cluster/infra && pytest     # CDK tests (check the synthesized CloudFormation template)
```

### Run the API locally

The deployed API can only be reached from inside the VPC, so test it locally. The worker needs the `placement` and `tenants` tables even locally, so [service/compose.yaml](service/compose.yaml) runs it next to DynamoDB Local and creates the tables at startup:

```
cd worker-cluster/service
docker compose up --build
```

Then, from another terminal:

```
curl localhost:8080/health
curl -X POST localhost:8080/tenants/acme
# Locally there's no control plane, so mark the tenant ACTIVE yourself:
docker compose exec worker python -c "import boto3; boto3.client('dynamodb', endpoint_url='http://dynamodb:8000').put_item(TableName='tenants', Item={'tenant_id': {'S': 'acme'}, 'status': {'S': 'ACTIVE'}})"
curl -X POST localhost:8080/tenants/acme/execute \
  -H 'content-type: application/json' \
  -d '{"sql": "CREATE TABLE t (x INTEGER)"}'
curl -X POST localhost:8080/tenants/acme/execute \
  -H 'content-type: application/json' \
  -d '{"sql": "INSERT INTO t VALUES (?)", "params": [1]}'
curl -X POST localhost:8080/tenants/acme/execute \
  -H 'content-type: application/json' \
  -d '{"sql": "SELECT * FROM t"}'
```

Stop with Ctrl+C, then `docker compose down`. All data is in memory and is lost when you stop. A plain `docker run` of the image fails at startup because no tables are configured.

### Deploy

Docker must be running: `cdk deploy` builds the image from `service/` and pushes it to the CDK bootstrap ECR repository.

#### One-time setup: Docker credential store (Linux with Docker Desktop)

To push the image, `cdk deploy` runs `docker login` to ECR, and Docker has to save that login somewhere. If Docker Desktop is installed, `~/.docker/config.json` contains `"credsStore": "desktop"`. On Linux that saves logins in [`pass`](https://www.passwordstore.org/), a password manager encrypted with a GPG key. If `pass` hasn't been set up, the deploy fails with:

```
error storing credentials ... pass not initialized ... Error: password store is empty. Try "pass init".
```

Set it up once per machine:

1. Create a GPG key. Enter your name and email when prompted, and choose a passphrase:
   ```
   gpg --generate-key
   ```
2. Copy the key ID gpg prints (a 40-character hex string). To see it again later, run `gpg --list-secret-keys`.
3. Create the password store with that key:
   ```
   pass init <KEY_ID>
   ```
4. Re-run the deploy. During `docker login`, you may be asked for the GPG passphrase.

To check the setup without deploying, log in to ECR directly:
```
aws ecr get-login-password --region us-east-2 \
  | docker login --username AWS --password-stdin <ACCOUNT_ID>.dkr.ecr.us-east-2.amazonaws.com
```
It should print `Login Succeeded`.

#### Deploy commands

```
cd worker-cluster/infra
cdk bootstrap        # once per account, in us-east-2
cdk deploy
```

The stack outputs `VpcId`, `PrivateSubnetId`, `TenantBucketName`, `ClusterName`, `ServiceName`, `PlacementTableName`, `TenantsTableName`, `RouterAlbDns`, `EdgeDataPlaneContext`, `DashboardUrl` and `RunBackupVerifier`, and writes the SSM parameters the control plane needs. Deploy the control plane stack after this one. To check the deploy worked:

1. In the ECS console, open the cluster and confirm the service's task is **RUNNING**.
2. In CloudWatch Logs, open the stack's log group (stream prefix `worker`) and look for `Uvicorn running on http://0.0.0.0:8080`.

Each deploy stops the old task before starting the new one, so expect a short outage.

### Tear down

```
cd worker-cluster/infra
cdk destroy
```

> **Warning:** `cdk destroy` empties and deletes the tenant bucket. **All tenant data in S3 is deleted.**

### Known limitations

- **Reassignment is manual until failover is switched on.** The workers now have `adopt` (CL-06), so the control plane's failover workflow can move a stopped task's tenants on its own, once it's deployed with `-c placementFailoverEnabled=true`. Until then, after a deploy or crash, tenants are unavailable (`503 TENANT_UNAVAILABLE`) until they're reassigned by hand.
- **Replication doesn't run locally.** `docker compose` sets no bucket, so replication is off.
- **Litestream's behavior on SIGTERM isn't fully confirmed.** Its docs say it does a final sync on "a shutdown signal" without naming which signals. A flush counts only if Litestream exits 0, so a drain fails safe (`FLUSH_FAILED`) if it doesn't. Check the logs (`flushed <tenant> to S3`) on the first real drain or shutdown. The test uses a fake Litestream, so it doesn't check this.
- **No direct access from outside the VPC.** Clients go through the edge API, its VPC link and the router's internal ALB.
- **One task, one AZ.** No high availability, and there's an outage during each deploy.
- **No authentication on the API.** Anything inside the VPC can call it.
- **The lease is checked before a statement, not during it.** A statement already running when the lease is lost can still finish. Its last writes can only reach its own, older `gen-{epoch}` prefix in S3, never the new owner's.
- **Each `/execute` makes two DynamoDB reads** (placement and tenants), with no caching.
