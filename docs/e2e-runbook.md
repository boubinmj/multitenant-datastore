# End-to-end test runbook: one tenant, start to finish

One pass through the happy path on the dev stacks (us-east-2): create a tenant, run SQL
through the edge, suspend and resume it, and delete it. `controller/scripts/e2e_happy_path.py`
does every step after the deploy and prints `PASS`, `FAIL`, `BLOCKED` or `SKIP` for each.
`BLOCKED` means the step needs a worker endpoint that isn't built yet (listed at the end); it
does not make the run fail.

## What works today and what doesn't

| Step | Status on `main` | Needs |
|---|---|---|
| Provision (`POST /v1/admin/tenants` -> `ACTIVE`) | Works | Worker `POST /tenants/{id}` (exists) |
| SQL through the edge (`/v1/exec`, `/v1/query`) | Works | `dataPlane` in `edge/infra/cdk.json` matching the deployed ALB |
| Suspend / resume | Works | Nothing: a status write, enforced by the edge and the worker guards |
| Move: rebalance **dry run** | Works | Nothing: plans moves without making them |
| Move: real rebalance | **Blocked** | Worker `drain` (CL-10) and `adopt` with `check_only` (CL-06) |
| Failover on task stop | **Blocked** | Worker `adopt` (CL-06) |
| Delete a placed tenant | **Blocked at `ReleaseOnWorkers`** | Worker `DELETE /tenants/{id}`; the tenant stays `DELETING` until then |
| Delete a tenant that was never placed | Works | Nothing |

## 1. Before you start

- AWS CLI signed in to the team account, region `us-east-2`; CDK CLI; Docker (the worker image
  is built during its deploy).
- At the repo root: `python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt`.
- Tests are green: `make controller-test`, `cd worker-cluster/service && pytest -q`,
  `make edge-test`, `ruff check .`.

## 2. Deploy, in this order

Each stack reads what the one before it published, so the order matters.

| # | Command | Why this order | Check |
|---|---|---|---|
| 1 | `make cluster-deploy` | Publishes the SSM parameters below and the ALB the edge needs | Outputs `EdgeDataPlaneContext`, `ClusterName`, `ServiceName` |
| 2 | Compare `EdgeDataPlaneContext` with `dataPlane` in `edge/infra/cdk.json`; paste it over if anything differs | The edge's VPC link points at that ALB. `cdk.json` holds the values from an earlier deploy | `git diff edge/infra/cdk.json` |
| 3 | `make controller-deploy` | Reads the cluster's SSM parameters at deploy time; publishes the tenant API's ARN | Output of `aws ssm get-parameter --name /mtdb/dev/control-plane/tenant-api-lambda-arn` |
| 4 | `make edge-deploy` | Reads the tenant API's ARN from SSM and wires the admin routes to it | Outputs `ApiUrl`, `UserPoolId`, `SdkClientId` |

`edge/infra/cdk.json` sets `tenantApiArnParameter`, so an edge deploy fails while that SSM
parameter doesn't exist yet: deploy the control plane first. Without `tenantApiArnParameter`, the
admin routes answer `501 NOT_IMPLEMENTED`. The tenant API finds the edge through the `ApiId`
output of `EdgeStack` at run time, so the edge must be deployed before the first tenant is
created.

SSM parameters the deploys rely on (the script checks them all):

| Parameter | Written by | Read by |
|---|---|---|
| `/mtdb/dev/worker-cluster/vpc-id` | WorkerClusterStack | ControlPlaneStack (create_db, release_tenant, move, failover Lambdas) |
| `/mtdb/dev/worker-cluster/private-subnet-id` | WorkerClusterStack | ControlPlaneStack |
| `/mtdb/dev/worker-cluster/cluster-name` | WorkerClusterStack | ControlPlaneStack (assign, plan, failover rule) |
| `/mtdb/dev/worker-cluster/service-name` | WorkerClusterStack | ControlPlaneStack |
| `/mtdb/dev/worker-cluster/tenant-bucket-name` | WorkerClusterStack | ControlPlaneStack (delete_backups) |
| `/mtdb/dev/control-plane/tenant-api-lambda-arn` | ControlPlaneStack | EdgeStack (`tenantApiArnParameter` in `edge/infra/cdk.json`) |

Switches: leave them all **off** for this run. Each is a CDK context value on the control plane,
passed as `make controller-deploy CDK_ARGS="-c name=true"`.

| Context value | Default | Turn on when |
|---|---|---|
| `placementRebalanceEnabled` | off | Workers have `drain` and `adopt` (with `check_only`) |
| `placementFailoverEnabled` | off | Workers have `adopt` |
| `requireWorkerDelete` | off | Every worker has `DELETE /tenants/{id}` |

## 3. One admin user (once)

```sh
POOL=$(aws cloudformation describe-stacks --stack-name EdgeStack \
  --query "Stacks[0].Outputs[?OutputKey=='UserPoolId'].OutputValue" --output text)
aws cognito-idp admin-create-user --user-pool-id $POOL --username you@example.com \
  --message-action SUPPRESS --user-attributes Name=email,Value=you@example.com \
  Name=email_verified,Value=true Name=custom:tenant_id,Value=admin
aws cognito-idp admin-set-user-password --user-pool-id $POOL --username you@example.com \
  --password '<12+ chars, upper, lower, digit>' --permanent
aws cognito-idp admin-add-user-to-group --user-pool-id $POOL --username you@example.com \
  --group-name admin
```

`custom:tenant_id` is required on every user and can't be changed later; any value works for an
admin.

## 4. Run it

```sh
export MTDS_ADMIN_USERNAME=you@example.com MTDS_ADMIN_PASSWORD='...'
make controller-e2e ARGS="--rebalance-dry-run"
```

Each run creates a new tenant `e2e-<UTC timestamp>` (tenant ids are never reused) and a tenant
user `e2e+<tenant>@example.com`, which it deletes at the end. `--keep` leaves both in place and
skips the delete. `--tenant` picks the id; it must be new: if the tenant already exists the run
stops at step 1 and never deletes it (only a tenant the run created itself is torn down).

## 5. What each step does and what to expect

| # | Step | What the script does | Expected today |
|---|---|---|---|
| 0 | Preflight | SSM parameters, `EdgeStack` outputs, running worker tasks, switch states | `PASS`. `FAIL` if the rebalance or failover rule is enabled, missing, or its state can't be read |
| 1 | Provision | `POST /v1/admin/tenants`, then `GET` every 5 s until `ACTIVE`; stops early if the provision run failed | `PASS` in about 10–30 s, with an `owner_task` |
| 2 | Tenant user | Cognito user with `custom:tenant_id`, group `tenant_user` | `PASS` |
| 3 | SQL | `CREATE TABLE`, `INSERT 1`, `SELECT` returns `[[1]]`; retries the first call while the edge still answers 403 (caches, up to ~15 s) | `PASS` |
| 4 | Suspend | `POST .../suspend`, then queries until they get 403 | `PASS` within ~15 s |
| 5 | Resume | `POST .../resume`, then queries until served; data still `[[1]]` | `PASS` within ~15 s |
| 6 | Rebalance dry run | Starts `mtdb-dev-placement-rebalance` with `{"dry_run": true}` | `PASS`; prints the plan, nothing moves |
| 7 | Delete | `DELETE`, then waits for `DELETED`, or for the delete run to fail | **`BLOCKED`**: the run stops at `ReleaseOnWorkers` with `WorkerDeleteUnsupported` (the worker answers `405`). Tenant stays `DELETING`; its backups, key and placement row are untouched; the edge already refuses it |

The script's exit code is 0 when nothing `FAIL`ed, so a run with only step 7 `BLOCKED` is a
success for now.

### By hand, if you prefer

```sh
API=$(aws cloudformation describe-stacks --stack-name EdgeStack \
  --query "Stacks[0].Outputs[?OutputKey=='ApiUrl'].OutputValue" --output text)
TOKEN=...   # admin access token, e.g. from the console or the SDK's Client.from_password
curl -s -X POST "${API}v1/admin/tenants" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"tenant_id": "acme-e2e"}'          # 202 PROVISIONING
curl -s "${API}v1/admin/tenants/acme-e2e" -H "Authorization: Bearer $TOKEN"     # ACTIVE
# create a tenant user as in step 3 above, with custom:tenant_id=acme-e2e and group tenant_user, then:
export MTDS_API_URL=$API MTDS_USERNAME=... MTDS_PASSWORD=...
PYTHONPATH=sdk python -m mtds exec "create table t (x integer)"
PYTHONPATH=sdk python -m mtds exec "insert into t values (1)"
PYTHONPATH=sdk python -m mtds query "select x from t"                           # [[1]]
curl -s -X POST "${API}v1/admin/tenants/acme-e2e/suspend" -H "Authorization: Bearer $TOKEN"
curl -s -X POST "${API}v1/admin/tenants/acme-e2e/resume"  -H "Authorization: Bearer $TOKEN"
curl -s -X DELETE "${API}v1/admin/tenants/acme-e2e"       -H "Authorization: Bearer $TOKEN"
```

## 6. If a step fails

| Symptom | Likely cause | Look at |
|---|---|---|
| Preflight: missing SSM parameter | Stacks deployed out of order, or an old worker stack | Deploy again in the order above |
| Admin calls answer `501 NOT_IMPLEMENTED` | Edge deployed without `tenantApiArnParameter` in its context | Restore it in `edge/infra/cdk.json`, `make edge-deploy` |
| Provision stuck in `PROVISIONING` | Run failed (`NoWorkerAvailable`, `WorkerUnavailable`, `NoLiveLease`) | `aws stepfunctions list-executions --state-machine-arn arn:aws:states:us-east-2:<account>:stateMachine:mtdb-dev-provision-tenant`; the script prints the error |
| SQL: `503 TENANT_UNAVAILABLE` | The owning worker task was replaced (redeploy, crash); failover is off | Provision a new tenant; don't deploy the cluster mid-test |
| SQL: `403` that never clears | No usage plan (create failed half-way) or the tenant isn't `ACTIVE` | `GET` the tenant; `make edge-tenant-usage TENANT=<id>` |
| SQL: HTML 502/504 | Router or ALB unhealthy, or a stale `dataPlane` in the edge | Step 2 of the deploy |

Don't retry a blocked delete in a loop: each failed attempt uses one of the API's 5 attempts,
after which `DELETE` answers `500 WORKFLOW_FAILED`. Leftover `e2e-*` tenants in `DELETING` are
harmless (no traffic is served for them) and finish with one more `DELETE` once the worker
endpoint ships.

## 7. Waiting on the worker cluster (Matt)

| Worker change | Unblocks | Contract |
|---|---|---|
| `DELETE /tenants/{id}` (stop Litestream, release the lease, remove the files; `409 TENANT_NOT_DELETING` unless the row says `DELETING`/`DELETED`) | Step 7; then deploy with `-c requireWorkerDelete=true` | [delete-workflow.md](interfaces/delete-workflow.md) |
| `POST /tenants/{id}/adopt`, incl. `check_only`, epoch check in the acquire (`409 EPOCH_MISMATCH`), serve only after the first snapshot | Failover; then `-c placementFailoverEnabled=true` | [placement-controller.md](interfaces/placement-controller.md) |
| `POST /tenants/{id}/drain` | Real rebalance moves (with `adopt`); then `-c placementRebalanceEnabled=true` | [placement-controller.md](interfaces/placement-controller.md) |
| `POST /tenants/{id}` and `adopt` refuse `DELETING`/`DELETED` tenants; heartbeat stops renewing them | Closes a race between a late provision and a delete | [delete-workflow.md](interfaces/delete-workflow.md) |

A draft of `drain` and `adopt` exists outside the repo (`cl-06-10/drain-adopt.diff`), written
before CL-07 replication merged; it has no `check_only`, no epoch check in the acquire and no
`DELETE`, so it needs those before either switch is turned on.
