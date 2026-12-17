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
| Move: real rebalance | **Ready, switched off** | `drain` (CL-10) and `adopt` with `check_only` (CL-06) are built. Deploy with `-c placementRebalanceEnabled=true` to turn it on |
| Failover on task stop | **Ready, switched off** | `adopt` (CL-06) is built. Deploy with `-c placementFailoverEnabled=true` to turn it on |
| Delete a placed tenant | Works once the workers are deployed with `DELETE /tenants/{id}` | Nothing |
| Delete a tenant that was never placed | Works | Nothing |
| Lease takeover + recovery, **by hand** (kill the owner, re-assign with the `create_db` Lambda) | Works | Worker `POST /tenants/{id}` (exists): acquires the expired lease at epoch + 1 and restores from S3 |
| Lease takeover + recovery, **automatic** (failover workflow) | **Ready, switched off** | `-c placementFailoverEnabled=true` |

Recipes for each scenario, by hand, are in [section 8](#8-scenario-recipes-by-hand); where to
look when something is stuck is in [section 9](#9-debugging-guide).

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

**Admin console on your own stacks.** The console's API URL, Cognito domain and app client id
come from the same deployment. After `make edge-deploy`, run `make console-config` once: it
writes the untracked `console/config.local.json` from the `EdgeStack` outputs `ApiUrl`,
`HostedUiBaseUrl` and `ConsoleClientId`, and `make console` uses it. To switch stacks for one
run instead, export all three of `MTDS_API_URL`, `MTDS_COGNITO_DOMAIN` and
`MTDS_CONSOLE_CLIENT_ID`; setting only some of them is refused. With neither, the console uses
the shared dev deployment.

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

Each run creates a new tenant `e2e-<UTC timestamp>-<4 hex>` (tenant ids are never reused) and a
tenant user `e2e+<tenant>@example.com`, which it deletes at the end. `--keep` leaves both in place and
skips the delete. `--tenant` picks the id; it must be new: if the tenant already exists the run
stops at step 1 and never deletes it (only a tenant the run created itself is torn down). To
prove a `202` is its own create and not a replay of another run's (the API answers `202` to a
repeated create while the tenant is `PROVISIONING`), each run asks for its own
`quota.requests_per_day` (100000 plus a random token); another run's create then gets `409`.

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
| 7 | Delete | `DELETE`, then waits for `DELETED`, or for the delete run to fail | `PASS` with workers that have `DELETE /tenants/{id}`. With older workers: `BLOCKED`, the run stops at `ReleaseOnWorkers` with `WorkerDeleteUnsupported` (the worker answers `405`), and the tenant stays `DELETING` with its backups, key and placement row untouched |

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
export MTDS_CLIENT_ID=$(aws cloudformation describe-stacks --stack-name EdgeStack \
  --query "Stacks[0].Outputs[?OutputKey=='SdkClientId'].OutputValue" --output text)  # your stack's SDK client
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
after which `DELETE` answers `500 WORKFLOW_FAILED`. Leftover `e2e-*` tenants in `DELETING` from
before the worker endpoint shipped are harmless (no traffic is served for them) and finish with
one more `DELETE` now that the workers have it.

## 7. Waiting on the worker cluster (Matt)

| Worker change | Unblocks | Contract |
|---|---|---|
| ~~`DELETE /tenants/{id}` (stop Litestream, release the lease, remove the files; `409 TENANT_NOT_DELETING` unless the row says `DELETING`/`DELETED`)~~ **done** | Step 7; then deploy with `-c requireWorkerDelete=true` | [delete-workflow.md](interfaces/delete-workflow.md) |
| ~~`POST /tenants/{id}/adopt`, incl. `check_only`, epoch check in the acquire (`409 EPOCH_MISMATCH`), serve only after the first snapshot~~ **done (CL-06)** | Failover; then `-c placementFailoverEnabled=true` | [placement-controller.md](interfaces/placement-controller.md) |
| ~~`POST /tenants/{id}/drain`~~ **done (CL-10)** | Real rebalance moves (with `adopt`); then `-c placementRebalanceEnabled=true` | [placement-controller.md](interfaces/placement-controller.md) |
| ~~`POST /tenants/{id}` and `adopt` refuse `DELETING`/`DELETED` tenants~~ **done**; the heartbeat needed no change (see delete-workflow.md) | Closes a race between a late provision and a delete | [delete-workflow.md](interfaces/delete-workflow.md) |

`drain` (CL-10) and `adopt` (CL-06) are built; the old draft `cl-06-10/drain-adopt.diff` is
superseded. `DELETE /tenants/{id}` is built too, so nothing in this table is open.

## 8. Scenario recipes, by hand

Set these once per shell. All commands are AWS CLI v2 in `us-east-2`.

```sh
export AWS_REGION=us-east-2
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
SM=arn:aws:states:$AWS_REGION:$ACCOUNT:stateMachine
CLUSTER=$(aws ssm get-parameter --name /mtdb/dev/worker-cluster/cluster-name --query Parameter.Value --output text)
SERVICE=$(aws ssm get-parameter --name /mtdb/dev/worker-cluster/service-name --query Parameter.Value --output text)
API=$(aws cloudformation describe-stacks --stack-name EdgeStack \
  --query "Stacks[0].Outputs[?OutputKey=='ApiUrl'].OutputValue" --output text)
T=acme-e2e1                       # a NEW tenant id each time: ids are never reused
TOKEN=...                         # admin access token (console, or the SDK's Client.from_password)

# Helpers
placement() { aws dynamodb get-item --table-name mtdb-dev-placement --consistent-read \
  --key "{\"tenant_id\": {\"S\": \"$T\"}}" --output json; }
tenant()    { aws dynamodb get-item --table-name mtdb-dev-tenants --consistent-read \
  --key "{\"tenant_id\": {\"S\": \"$T\"}}" --output json; }
admin()     { curl -s -X "$1" "${API}v1/admin/tenants$2" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' ${3:+-d "$3"}; echo; }
tasks()     { aws ecs list-tasks --cluster $CLUSTER --service-name $SERVICE --query taskArns --output text; }
runs()      { aws stepfunctions list-executions --state-machine-arn $SM:$1 --max-items 5 \
  --query 'executions[].[name,status,startDate]' --output table; }
```

The placement row's fields: `owner_task` (task id), `owner_addr` (`ip:port`), `lease_until`
(Unix ms), `epoch` (goes up by 1 on every acquire, never down). A lease is **live** while
`lease_until` is in the future. Workers renew every 10 s for 30 s, so a healthy row's
`lease_until` moves forward every 10 s and stays 20–30 s ahead of now (`date +%s000`).

### 8.1 Create

```sh
admin POST "" "{\"tenant_id\": \"$T\"}"     # 202, "status": "PROVISIONING"
runs mtdb-dev-provision-tenant              # provision-$T-...  RUNNING, then SUCCEEDED
admin GET /$T                               # "status": "ACTIVE", "owner_task" set
placement                                   # owner_task, owner_addr, lease_until, epoch = 1
```

Then make a tenant user (section 3, with `custom:tenant_id=$T` and group `tenant_user`) and run
SQL as in section 5 ("By hand"). Expected: `create table`, `insert`, then `query` returns `[[1]]`.

### 8.2 Suspend and resume

```sh
admin POST /$T/suspend                      # 200, SUSPENDED
sleep 20; PYTHONPATH=sdk python -m mtds query "select x from t"   # 403 FORBIDDEN
placement                                   # unchanged: the lease is kept while suspended
admin POST /$T/resume                       # 200, ACTIVE
sleep 20; PYTHONPATH=sdk python -m mtds query "select x from t"   # [[1]] again
admin POST /$T/resume                       # 409 INVALID_STATE (already ACTIVE)
```

### 8.3 Delete

```sh
admin DELETE /$T                            # 202, DELETING
runs mtdb-dev-delete-tenant                 # today: FAILED
aws stepfunctions describe-execution --query '[status,error]' \
  --execution-arn $(aws stepfunctions list-executions --state-machine-arn $SM:mtdb-dev-delete-tenant \
     --max-items 1 --query 'executions[0].executionArn' --output text)
# today: ["FAILED", "WorkerDeleteUnsupported"]: the owner answered 405 to DELETE /tenants/{id}
tenant                                      # status DELETING, kms_key_arn still set
```

With workers deployed before `DELETE /tenants/{id}` existed, the run stops at
`ReleaseOnWorkers`, the tenant stays `DELETING`, queries get 403, and the S3 prefix and key are
untouched. With the current workers, the run ends `SUCCEEDED`, the tenant is `DELETED`,
`tenants/$T/` is empty in the bucket, and the key is `PendingDeletion`. A tenant stuck from
before: `admin DELETE /$T` once more (the run is `-r1`). To see a delete **finish today**, delete a tenant
that has no live owner: e.g. kill its owner as in 8.4 and wait 30 s for the lease to lapse
first. The workers are then only asked as non-owners, and a `405` from them is just logged.

### 8.4 Lease takeover and recovery (owner task dies)

This works today, by hand: the automatic version is the failover workflow, which needs `adopt`.
The worker's `POST /tenants/{id}` already does a takeover: it acquires only an **expired or
released** lease, at epoch + 1, then restores the newest earlier generation from S3.

The worker service runs **one** task (`desired_count=1`), so killing it takes every tenant down
for a minute or two. Tell the team first (shared dev account), and don't do it during a demo.

```sh
# 0. Write something, and wait a few seconds so Litestream uploads it (lag is about 1 s).
PYTHONPATH=sdk python -m mtds exec "insert into t values (2)"
placement                                    # note owner_task, owner_addr, epoch (say e)

# 1. Kill the owner. ECS starts a replacement task with a new id and address.
OWNER=$(placement | python -c 'import json,sys; print(json.load(sys.stdin)["Item"]["owner_task"]["S"])')
aws ecs stop-task --cluster $CLUSTER --task "${OWNER%%/*}" --reason "e2e lease takeover test"
#   (owner_task is "<task id>/<suffix>" or the task id; use the id from `tasks` if this fails)

# 2. Watch the lease lapse: lease_until stops moving and falls behind now within 30 s.
watch -n 5 "aws dynamodb get-item --table-name mtdb-dev-placement --consistent-read \
  --key '{\"tenant_id\": {\"S\": \"$T\"}}' --query 'Item.[owner_task.S,lease_until.N,epoch.N]' --output text; date +%s000"
PYTHONPATH=sdk python -m mtds query "select x from t"   # 503 TENANT_UNAVAILABLE meanwhile

# 3. Once the replacement is RUNNING (`tasks`), ask the placement controller for candidates.
aws lambda invoke --function-name mtdb-dev-placement-assign --cli-binary-format raw-in-base64-out \
  --payload "{\"tenant_id\": \"$T\"}" /dev/stdout
#   {"candidates": ["10.0.x.y:8080"], "current_owner": null, ...}   (null: the lease has lapsed)

# 4. Take over: the provision step's Lambda sends POST /tenants/$T to the candidate.
aws lambda invoke --function-name mtdb-dev-provision-create-db --cli-binary-format raw-in-base64-out \
  --payload "{\"tenant_id\": \"$T\", \"candidates\": [\"10.0.x.y:8080\"]}" /dev/stdout
#   {"owner_addr": "10.0.x.y:8080", "owner_task": "...", "epoch": e+1, "created": true}

# 5. Check.
placement                                    # new owner_task/owner_addr, epoch e+1, lease moving
PYTHONPATH=sdk python -m mtds query "select x from t order by x"   # [[1], [2]]: restored from S3
```

What each answer means:

| Step 4 result | Meaning |
|---|---|
| `"epoch": e+1`, data back | Takeover and recovery worked: the new owner restored `gen-e` from S3 |
| `NoOwnerAccepted` (every task said `WRONG_OWNER`) | The old lease is still live: the old task is still stopping, or you ran it within 30 s. Wait and retry |
| `WorkerUnavailable` | The new task isn't serving yet (health checks). Wait for `tasks` to show it RUNNING |
| `503 RESTORE_FAILED` in the worker log | A backup exists but couldn't be restored; the worker released the lease and serves nothing (never an empty file) |
| Data missing the last writes | Writes after the last Litestream upload are lost (RPO about 1 s). Check `ReplicationLagSeconds` on the dashboard before killing |

**Fencing check, with two tasks.** `aws ecs update-service --cluster $CLUSTER --service $SERVICE
--desired-count 2`, wait until `tasks` lists two, then run step 4 with the **non-owner's**
address while the owner is alive: the answer is `NoOwnerAccepted` (the task said `409
WRONG_OWNER`), and the row is unchanged. That is the lease refusing a second owner. Then kill
the owner and run steps 2–5 with the survivor. Set the count back to 1 afterwards.

### 8.5 Failover workflow, without `adopt`

The plan step is read-only and can be called any time, rule on or off. Run it after step 1 of
8.4 to see what the failover workflow **would** do:

```sh
aws lambda invoke --function-name mtdb-dev-placement-plan-failover --cli-binary-format raw-in-base64-out \
  --payload '{"trigger": {"task_arn": "manual"}}' /dev/stdout
```

| Output | Meaning |
|---|---|
| `"wait_seconds": n` and the tenant in `held_by_stopped` | The dead task's lease is still live; the workflow would wait `n` s |
| the tenant in `adoptions` with `from_epoch` and `to_addr` | Orphaned: this is the adopt the workflow would send |
| `NoWorkerAvailable` | No running task yet (the replacement is still starting) |

Don't start the failover **state machine** (or turn on its rule) against workers deployed
before CL-06: their adopts get `404` and every tenant ends `unplaced`. Nothing breaks, but nothing is
recovered either. Same for the rebalance: only `{"dry_run": true}`.

## 9. Debugging guide

### Where each flow leaves a trace

| Flow | State machine | Lambdas (logs in `/aws/lambda/<name>`) | Rows |
|---|---|---|---|
| Admin API (create, suspend, resume, delete) | starts the two below | `mtdb-dev-tenant-api` | `mtdb-dev-tenants` |
| Provision | `mtdb-dev-provision-tenant` | `mtdb-dev-placement-assign`, `mtdb-dev-provision-create-db` | tenants: `status`, `kms_key_arn`; placement: new lease |
| Delete | `mtdb-dev-delete-tenant` | `mtdb-dev-placement-assign`, `mtdb-dev-delete-release-tenant`, `mtdb-dev-delete-backups` | tenants: `status`; S3 `tenants/<id>/` |
| Rebalance | `mtdb-dev-placement-rebalance` | `mtdb-dev-placement-plan-rebalance`, `mtdb-dev-placement-move-tenant` | placement: epoch + 1 per move |
| Failover | `mtdb-dev-placement-failover` | `mtdb-dev-placement-plan-failover`, `mtdb-dev-placement-failover-adopt` | placement: epoch + 1 per adoption |
| Data requests | none | `EdgeStack` authorizer (output `AuthorizerFunctionName`) | reads tenants `status` |
| Router and workers | none | ECS log groups of `WorkerClusterStack` (below) | placement: leases, renewed every 10 s |

```sh
# Lambda logs, last 15 minutes, following
aws logs tail /aws/lambda/mtdb-dev-provision-create-db --since 15m --follow
# Worker and router logs (stream prefixes "worker", "router", "xray")
aws logs describe-log-groups --query "logGroups[?contains(logGroupName,'WorkerCluster')].logGroupName"
aws logs tail <worker log group> --since 15m --filter-pattern "$T"
# Why a run failed: the last events of its history
aws stepfunctions get-execution-history --reverse-order --max-items 8 --execution-arn <arn> \
  --query 'events[].[type,stateEnteredEventDetails.name,executionFailedEventDetails.error,executionFailedEventDetails.cause]' --output table
# Switches
for sm in mtdb-dev-placement-rebalance mtdb-dev-placement-failover; do
  for r in $(aws events list-rule-names-by-target --target-arn $SM:$sm --query RuleNames --output text); do
    aws events describe-rule --name $r --query '[Name,State]' --output text; done; done
```

Every edge error has a `request_id`: search the authorizer's log and the API Gateway access log
(`EdgeStack` output `AccessLogGroup`) for it.

### Reading a stuck or failed state

| What you see | What it means | What to do |
|---|---|---|
| Tenant `PROVISIONING`, run `RUNNING` in `PickOwner` | Retrying `NoWorkerAvailable` (no running task) | Check `tasks`; it gives up after 4 retries |
| Tenant `PROVISIONING`, run `FAILED` | Error in the run (`WorkerUnavailable`, `NoOwnerAccepted`, `NoLiveLease`); rolled back, key scheduled for deletion | Fix the cause, then the same `POST` again (starts `-r1`); 5 attempts, then `500 WORKFLOW_FAILED` |
| Tenant `ACTIVE`, queries `503 TENANT_UNAVAILABLE` | No live lease: the owner died (failover is off) or a move is under way | `placement`: `lease_until` in the past means orphaned; recover as in 8.4 |
| Tenant `ACTIVE`, `owner_task` null in `GET` | No placement row or no owner | `placement`; recover as in 8.4 |
| Tenant `DELETING`, run `FAILED` with `WorkerDeleteUnsupported` | The owner runs a worker image from before `DELETE /tenants/{id}` | Deploy the worker cluster stack, then one more admin `DELETE` |
| Tenant `DELETING`, run `FAILED` with `TenantNotDeleting` | A worker read another status: the row and the worker disagree | Look at the `tenant` row and the worker log |
| Rebalance output `orphaned` / `epoch_changed` / `adopt_pending` with `reconcile_more: false` | Possibly no owner, logged at ERROR | `placement`; recover as in 8.4 |
| `lease_until` not moving on a RUNNING task | The worker's heartbeat stopped (renew failed, DynamoDB unreachable) | Worker log: `renewing lease ... failed`, `lost lease` |
| Epoch went up by more than 1 per move | Rollbacks: target acquired, failed, source took it back (`e+2`) | Move Lambda log, `detail` of the result |
| `403` for an `ACTIVE` tenant | Authorizer cache (up to ~15 s), or no usage plan | Wait 20 s; `make edge-tenant-usage TENANT=$T` |

### SQS and DLQs

None of these flows uses a queue yet. The CP-10 queues (`mtdb-dev-migrations-q`,
`mtdb-dev-maintenance-q` and their `-dlq`, PR #83) are deployed with the control plane, but
nothing produces or consumes them yet, so they stay empty during these tests. A message in a DLQ
sets off `mtdb-dev-*-dlq-depth`; the runbook for that is in
[work-queues.md](interfaces/work-queues.md). Step Functions and the Lambdas above have no DLQ:
a failure shows up as a `FAILED` execution, not as a queued message.

## 10. What needs the worker endpoints, and what to test now

| Scenario | Today | After Matt's change |
|---|---|---|
| Create, SQL, suspend, resume | Works (8.1, 8.2) | |
| Delete of a placed tenant | Finishes (8.3), with current workers | then `-c requireWorkerDelete=true` |
| Delete of a tenant without a live owner | Works (8.3) | |
| Lease expiry after a task dies | Observable (8.4 step 2) | |
| Lease takeover + restore from S3 | By hand with `create_db` (8.4) | `adopt`: the failover workflow does it on its own |
| Fencing (a second task can't take a live lease) | Two tasks, 8.4 | |
| Failover plan | `plan-failover` Lambda directly (8.5) | `adopt`: start the workflow, then `-c placementFailoverEnabled=true` and kill a task |
| Rebalance | `{"dry_run": true}` only | `drain` + `adopt` (`check_only`): real moves, then `-c placementRebalanceEnabled=true` |
