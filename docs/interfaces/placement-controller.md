# Placement controller (CP-07, CP-08)

Decides which worker task owns each tenant: where a new tenant goes (assign), which
tenants move when the tasks are uneven (rebalance), and where the tenants of a stopped task go
(failover, CP-08). Defined in
`controller/infra/control_plane/placement_controller.py` (`ControlPlaneStack`), code in
`controller/infra/lambdas/placement/`.

**Status: PROPOSED.** The rebalance needs two worker endpoints: `drain` (CL-10) and
`adopt` (CL-06). Failover needs `adopt`. Both are built; the rebalance schedule and the
failover rule stay off until they're switched on (`placementRebalanceEnabled`,
`placementFailoverEnabled`). Open questions are at
the end.

## Who writes the placement table

The controller only **chooses**. The workers keep making every lease write (acquire, renew,
release), with the conditional writes in [placement-table.md](placement-table.md). This
answers open question 1 there: a worker acquires a tenant only when the control plane tells
it to (`POST /tenants/{id}` from provisioning, `adopt` from a move), and never on its own.
Because the epoch goes up on every acquire, each move bumps the epoch by exactly one.

## Load

Load = the number of live leases a running task holds. Every tenant counts the same for now.
Leases on an address that is not a running ECS task are ignored (failover, CP-08, below,
handles those once they expire).

## Assign (new tenants)

| | |
|---|---|
| Lambda | `mtdb-dev-placement-assign` (outside the VPC: ECS + DynamoDB) |
| Called by | the provision workflow's `PickOwner` step ([provision-workflow.md](provision-workflow.md)) |
| Input | `{"tenant_id"}` |
| Output | `{"candidates": ["ip:port", ...], "current_owner": "ip:port" \| null, "load": {"ip:port": n}}` |
| Order | the tenant's live owner (a retried provision goes back to it), then running tasks with the fewest tenants first, ties by address |
| Error | `NoWorkerAvailable` when there is no running task and no live owner (the workflow retries it) |

This replaces the CP-05 stand-in `pick_owner` (`mtdb-dev-provision-pick-owner`), with the same
input and output.

## Rebalance

State machine `mtdb-dev-placement-rebalance`:

```
PlanRebalance ──► HasMoves
                   ├─ skipped / dry run / no moves ─► NothingToMove
                   └─ moves ─► MoveEach (Map, one move at a time) ─► Rebalanced

MoveEach item:
  MoveTenant ─► MoveSettled?
                 ├─ reconcile_more ─► WaitToReconcile (30 s) ─► ReconcileMove ─► MoveSettled?
                 └─ otherwise ─► MoveDone
```

| Step | Lambda | Where | What it does |
|---|---|---|---|
| `PlanRebalance` | `mtdb-dev-placement-plan-rebalance` | outside the VPC | Reads running tasks, live leases and tenant status. Plans moves from the busiest task to the idlest while they differ by `threshold` or more, at most `max_moves`. Only `ACTIVE` tenants move; the others still count as load. Plans nothing if another run is in progress |
| `MoveTenant` | `mtdb-dev-placement-move-tenant` | inside the worker VPC | The drain handshake below, for one tenant |
| `ReconcileMove` | the same Lambda, called with an `adopt_pending` output | inside the worker VPC | Settles a move whose restore was still running (below) |

Input (all optional):

| Field | Default | Range | Meaning |
|---|---|---|---|
| `dry_run` | `false` | | Plan only; the output shows `plan.moves`, `plan.load`, `plan.load_after` |
| `max_moves` | 3 | 0 to 20 | Moves per run. Each move makes its tenant unavailable for a few seconds |
| `threshold` | 2 | 2 or more | Smallest gap (busiest minus idlest) worth a move. 2 means a spread of 1 counts as balanced (a move across a gap of 1 would only swap the sides) |

Schedule: EventBridge rule every 10 minutes with `{"dry_run": false}`. It is created
**disabled**; turn it on with the CDK context value `placementRebalanceEnabled=true` once the
workers have `drain` and `adopt`. Start by hand with:

```sh
aws stepfunctions start-execution --region us-east-2 \
  --state-machine-arn arn:aws:states:us-east-2:<account>:stateMachine:mtdb-dev-placement-rebalance \
  --input '{"dry_run": true}'
```

### Drain handshake (one move)

The plan gives `{"tenant_id", "from_addr", "from_task", "from_epoch", "to_addr"}`. With `e` =
`from_epoch`:

1. `POST http://{from_addr}/tenants/{id}/drain` with `{"epoch": e}` to the **source**.
2. If it answers `200 {"released": true}`: `POST http://{to_addr}/tenants/{id}/adopt` with
   `{"from_epoch": e}` to the **target**. It acquires (epoch `e+1`) and restores.
3. If the target does not adopt, or the drain got no answer: the same `adopt` to the
   **source**, which takes the tenant back (or keeps it, if it never released).
4. If the source answers `409 WRONG_OWNER` here, that is **not yet final**. A target whose adopt
   timed out may still be restoring while holding the lease, and may fail later and release it.
   So the controller asks the source again every 10 s for up to 180 s. When the window ends, it
   probes the target with a **check-only** `adopt` (`{"from_epoch": e, "check_only": true}`,
   only if the target was asked in step 2). It never acquires, so a target that released after
   a failed restore is not made to restore again. `200` means the target finished late and
   owns the tenant (`moved`). `409 WRONG_OWNER` means it does not hold the lease (it may just
   have released it), so the source is asked once more and takes it back if it can
   (`rolled_back`). `503` means its restore is **still running**. **No reply** (a timeout, or
   the connection reset or dropped after the request went out) means nobody knows: the target
   may hold the lease, or the adopt from step 2 may still be restoring. Both make the move `adopt_pending`, not
   `orphaned` (the same if the source's last adopt-back answered `503` or got no reply).
   Only an error answer, or a request that was never sent (connection refused, host
   unreachable), from both ends it as `orphaned`.
5. **Reconcile** an `adopt_pending` move: the workflow waits 30 s and calls the Lambda again
   with the pending output, up to 20 times (about 10 minutes). Each call sends `adopt` to the
   **source first**: `200` means the target's restore failed and released the lease, and the
   source took the tenant back (`rolled_back`). If the source answers `409 WRONG_OWNER`, the
   **target** gets a check-only `adopt`: `200` is `moved`; `409 WRONG_OWNER` means it does
   not hold the lease (its restore may have failed and released it after the source's answer),
   so the **source** is asked once more: `200` is `rolled_back`, `409 WRONG_OWNER` is
   `owner_changed` (a third task holds it). `503`, no reply or no connection stays
   `adopt_pending`. After step 2 the controller never sends the target an `adopt` that can
   acquire, so a target that released is never made to restore again. When the attempts run out it stays
   `adopt_pending` with `reconcile_more: false`, logged at ERROR, for an operator or the orphan
   sweep (CP-09).

| Outcome | When | State afterwards |
|---|---|---|
| `moved` | drain 200, target adopt 200 | target owns the tenant at `e+1` |
| `owner_changed` | drain `409 WRONG_OWNER` (source no longer holds `e`), or an adopt `409 WRONG_OWNER` | someone else moved it; nothing done |
| `drain_refused` | drain answered anything else | source still owns it at `e` |
| `moved` (late) | target timed out, then finished restoring; found out by the last adopt to the target | target owns it; `detail` says so |
| `rolled_back` | target failed, source adopted back (possibly after waiting for the target to release, or in a reconcile call) | source owns it (`e+2` if the target had acquired first, `e+1` if only the source re-acquired, `e` if it never released) |
| `adopt_pending` | a restore was still running (`503`), or the last `adopt` got no reply (timeout, reset), when the rollback window ended | not final: the restoring task holds the lease. Reconciled as above; `reconcile_more: false` once the attempts are used up (logged at ERROR) |
| `epoch_changed` | the source refused its adopt-back with `409 EPOCH_MISMATCH`, also when asked again at the epoch it reported | possibly no owner until failover / orphan sweep (CP-08, CP-09), which plan from the current epoch. Logged at ERROR |
| `orphaned` | nobody adopted, also after the rollback wait, and every last `adopt` got an error answer or was never sent (refused, unreachable) (or the source could not be reached to confirm it kept the tenant) | possibly no owner until failover / orphan sweep (CP-08, CP-09). Logged at ERROR |

Every output also has `target_asked` (the target got an `adopt` in step 2),
`reconcile_attempts` and `reconcile_more` (true only for `adopt_pending` with attempts left).

**`409 EPOCH_MISMATCH`** (the adopt below acquires only while the epoch is still
`from_epoch`): from the target in step 2 it is handled like a failed adopt, so the move rolls
back to the source. From the source, the adopt-back is sent **once more** with the `epoch` the
answer reports. The usual case is a target that acquired (`e+1`), failed its restore and
released: the source then acquires `e+2` and restores from the newest generation, which is
safe because that generation was never served (rule 4 of `adopt` below). A second mismatch, or
one without an `epoch`, ends the move as `epoch_changed`.

Each move's outcome is in the run's output under `results`. A move never raises for a worker
answer, so one bad move doesn't stop the others. Retrying a move is safe: the drain is fenced
by `e`, so a repeat after a finished move gets `WRONG_OWNER` and does nothing.

Timeouts: drain 60 s (the source's final WAL sync), adopt 120 s (the target's restore), then
the rollback wait of up to 180 s. The move Lambda's timeout (about 12 minutes) covers drain +
adopt + the rollback wait + one last adopt on each task. A reconcile call sends at most two
adopts; the wait between calls is in the workflow, not the Lambda.

### Worker endpoints needed (CL-10, CL-06)

Both are built: `drain` (CL-10) and `adopt` (CL-06, `adopt_tenant` in
`worker-cluster/service/app/main.py`). Both answer in the edge error format
(`{"error": {"code", ...}}`).

As built, `adopt` answers `503` **only** while its own restore of the tenant is running
(`TENANT_RESTORING`). Every other failure is `500 ADOPT_FAILED` after releasing the lease, or
`500` before acquiring (e.g. DynamoDB unreachable), so the controller never mistakes it for
"restoring". "Has a snapshot" is implemented as "has a file starting at TXID 1" (Litestream
v0.5 writes one on its first upload and with every snapshot, and restores from it). A `drain`
during a restore gets `409 TENANT_RESTORING` (`drain_refused`).

**`POST /tenants/{id}/drain`**, body `{"epoch": e}` (CL-10, built: `drain_tenant` in
`worker-cluster/service/app/main.py`). Besides `200` and `409 WRONG_OWNER` it can answer
`503 FLUSH_FAILED` or `503 PLACEMENT_UNAVAILABLE` (still the owner, serving again) and
`409 DRAIN_IN_PROGRESS` (a drain of the same tenant is running); all of these are
`drain_refused`.

1. If this task does not hold the tenant's lease at epoch `e`: `409 WRONG_OWNER`.
2. Stop taking new statements for the tenant (they get `409 WRONG_OWNER`, so the router
   retries against the new owner).
3. Take the tenant lock, so the running statement finishes.
4. Final WAL sync to `gen-{e}` (stop Litestream for the tenant and wait for its shutdown sync,
   CL-07).
5. `release(lease)`: the epoch stays `e`.
6. Answer `200 {"tenant_id", "epoch": e, "released": true}`. Release is the last step, so any
   other answer means the task still owns the tenant.

**`POST /tenants/{id}/adopt`**, body `{"from_epoch": e}` or `{"from_epoch": e, "check_only": true}` (CL-06)

**Check-only** (`"check_only": true`): only report on a lease this task already holds, and
never acquire, restore or release anything. `200` with the lease (as in step 1 below) if it
holds a live lease and is serving, `503` while its restore is still running, and
`409 WRONG_OWNER` if it does not hold a live lease. The controller sends this to the target
after its first adopt, so a target that released after a failed restore is never made to
acquire and restore again. A worker that ignored the flag would acquire, so it must be
supported before the rebalance schedule is turned on.

Without the flag:

1. If this task already holds a live lease on the tenant: answer `200` with that lease (no new
   acquire). This makes adopt idempotent, which the rollback relies on. While a restore for the
   tenant is still running on this task, answer `503` (not `200`) and do not start a second
   restore: the controller asks again after a timeout, and `200` must mean "restored and
   serving".
2. `acquire(tenant, task, addr)` **with the epoch check in the same conditional write**
   (required, CP-08 review): `(attribute_not_exists(owner_task) OR lease_until < :now) AND
   epoch = :from_epoch`, then `ADD epoch 1`, so the epoch becomes `e+1`. If the write fails,
   read the item: a live lease held by another task is `409 WRONG_OWNER`; a free lease at an
   epoch other than `e` is `409 EPOCH_MISMATCH` with the current epoch in the body
   (`{"error": {"code": "EPOCH_MISMATCH", ...}, "epoch": <current>}`; DynamoDB's
   `ReturnValuesOnConditionCheckFailure=ALL_OLD` gives it without a second read). Never
   acquire on a free lease alone: if another task acquired and released after the controller
   read `e`, restoring `gen-{e}` would drop everything written under the newer epoch. A check
   after acquiring is too late (the lease is taken and the restore started).
3. Restore the database from `gen-{e}` (snapshot + WAL). If `gen-{e}` has no snapshot (its
   owner acquired but never served, rule 4), restore from the newest earlier generation that
   has one. If this task still has a local file written under `e` (a rollback to the source),
   it may use that instead, but only a file written under exactly `e`.
4. Start replication to `gen-{e+1}`, and serve only once its **first snapshot is in S3**. So a
   generation without a snapshot was never served, and step 3's fallback to an earlier one
   loses nothing.
5. Answer `200 {"tenant_id", "epoch": e+1, "owner_task", "owner_addr"}`. On a failed restore,
   release the lease and answer `5xx`, so the controller rolls back. A restore that is still
   running when the controller's call times out keeps the lease until it finishes or fails;
   either way it must end with the lease served or released, never left held and idle.

The tenant is unavailable from step 2 of drain until adopt answers; the router returns
`503 TENANT_UNAVAILABLE` after its short retry in between.

## Failover on task stop (CP-08)

When a worker task stops (crash, `StopTask`, a failed health check, scale-in, a deploy), its
tenants are placed on the running tasks once their leases have expired. There is no source to
drain: each new owner restores from what the old owner had already replicated to S3.

| | |
|---|---|
| Trigger | EventBridge rule `WorkerTaskStopped`: `aws.ecs` "ECS Task State Change", `lastStatus` `STOPPED`, the worker cluster, `group` `service:<worker service>`. Input `{"trigger": {"task_arn", "time"}}` |
| State machine | `mtdb-dev-placement-failover` |
| Lambdas | `mtdb-dev-placement-plan-failover` (outside the VPC: ECS + DynamoDB), `mtdb-dev-placement-failover-adopt` (inside the worker VPC; `GetItem` on the placement table through the VPC's DynamoDB gateway endpoint, egress on 443) |
| Switch | the rule is created **disabled**; turn it on with the CDK context value `placementFailoverEnabled=true` once the workers have `adopt` (CL-06) |

```
PlanFailover ──► LeasesExpired?
                  ├─ wait_seconds > 0 ─► WaitForLeases ─► PlanFailover
                  ├─ no adoptions ─► NothingToFailOver
                  └─ adoptions ─► AdoptEach (Map, 4 at a time) ─► PlanFailover (next round)

AdoptEach item:
  AdoptTenant ─► AdoptSettled?
                  ├─ reconcile_more ─► WaitToReconcileAdopt (30 s) ─► ReconcileAdopt ─► AdoptSettled?
                  └─ otherwise ─► AdoptDone
```

### Plan: which tenants, and where

The stop event is only the trigger. The plan sweeps the whole placement table each time, so a
task that shut down cleanly (it released its leases, so the items no longer name it) and two
tasks stopping close together are both covered. Only tenants whose status is `ACTIVE` or
`SUSPENDED` need an owner; `PROVISIONING` and `DELETING` belong to their workflows (CP-05,
CP-06), and `DELETED` needs none.

| Placement item | Meaning | What the plan does |
|---|---|---|
| live lease, `owner_addr` is a RUNNING task | healthy | nothing; counts as that task's load |
| live lease, `owner_addr` is not a RUNNING task | held by a stopped (or still stopping) task | wait until the latest such `lease_until` + 3 s (clock skew), then plan again. Nobody can acquire before then |
| no owner, or `lease_until` in the past, and an `epoch` | **orphaned** | adopt on a running task |
| no `epoch` (never acquired) | never placed | left to provisioning; listed in `never_placed` |

After 10 waits the plan goes ahead with the orphans it has and lists the rest in
`held_by_stopped`, logged at ERROR (a lease that keeps being renewed by a task ECS no longer
reports as RUNNING). With orphans but no running task (the service is still starting a
replacement) the plan raises `NoWorkerAvailable`, which the workflow retries for about 20
minutes.

**Rounds.** After every round of adoptions the workflow plans again, from a fresh read of the
placement table. A tenant whose adopt hit `EPOCH_MISMATCH`, was left `unplaced`, or whose new
owner died shows up again and is planned from its **current** epoch. The round that finds
nothing to adopt ends the run (`NothingToFailOver`, with the last round's outcomes in
`last_results`). After 3 rounds of adoptions the plan stops adopting and lists what is left in
`still_orphaned`, logged at ERROR.

Each orphan goes to the running task with the fewest tenants, counting the orphans already
given out in this run, so a dead task's tenants spread over the survivors. Two more tasks in
that order are kept as fallbacks. One adoption is `{"tenant_id", "from_epoch", "from_addr",
"to_addr", "candidates"}`, with `from_epoch` = the item's current `epoch` and `from_addr` the
last owner (for the logs only; the controller never calls it).

### Adopt: one tenant

`POST http://{to_addr}/tenants/{id}/adopt` with `{"from_epoch": e}`: the **same** request as the
rebalance's step 2. The target acquires (epoch `e+1`, a conditional write, so only one task can
win), restores from `gen-{e}` and serves.

| Answer | Outcome |
|---|---|
| `200 {"epoch"}` | `adopted` |
| `409 WRONG_OWNER` | `owner_changed`: another task holds the lease (another failover run, a rebalance). Nothing more done, never a second adopt |
| `409 EPOCH_MISMATCH` | `epoch_changed`: the lease is free but at a newer epoch than the plan read. The task took nothing. The fallbacks are **not** tried with the stale epoch; the next round replans from the current one |
| another error, or not sent (refused, unreachable) | the task did not take the lease: try the next candidate. None left: `unplaced`, logged at ERROR |
| `503`, or no reply (timeout, reset) | `adopt_pending`: that task may hold the lease and be restoring |

Reconcile an `adopt_pending` adoption (every 30 s, up to 20 times): a **check-only** adopt to
the pending task.

| Check-only answer | What happens |
|---|---|
| `200` | `adopted` |
| `503` | it is alive and still restoring: stays pending |
| `409 WRONG_OWNER` | it does not hold the lease (its restore failed and released it, or another task holds it): the remaining candidates get a normal adopt as above |
| no reply, refused, or an error answer | the task may have **died**, and a dead task never answers `WRONG_OWNER`. The placement item decides (strongly consistent `GetItem`): a live lease on the pending task stays pending; a live lease on another task is `owner_changed`; a free lease, or one that expired more than 3 s ago (clock skew), moves on to the remaining candidates. If the dead task had acquired (`e+1`), the candidate answers `EPOCH_MISMATCH` and the next round replans at `e+1` |

So a task that released after a failed restore is never made to restore again, and a task that
died mid-restore does not hold up the healthy fallbacks.

Every output also has `epoch`, `detail`, `tried`, `reconcile_attempts` and `reconcile_more`.
An `unplaced` tenant stays orphaned: the next failover run, or the orphan sweep (CP-09), places
it. CP-09 can be a schedule on this same workflow.

### Concurrent runs

Each stopped task starts its own run, and runs are not serialised. That is safe: every adopt
acquires with the conditional write of the lease protocol, so when two runs (or a run and a
rebalance move whose source has just released) pick the same orphan, one task wins and the
other answers `409 WRONG_OWNER` (`owner_changed`). The cost is that two runs may pile a few
tenants onto the same task; the next rebalance evens it out.

### What the worker must provide (CL-06)

`adopt` as specified above, including `check_only`, the **epoch check in the acquire**
(step 2, `409 EPOCH_MISMATCH` with the current epoch) and **serving only after the first
snapshot** (step 4). These are required before the failover rule or the rebalance schedule is
turned on. For failover specifically:

1. **Restore without a final sync.** The old owner never drained, so `gen-{e}` ends at its last
   Litestream sync. Restore the latest state there (snapshot + WAL); writes after that sync are
   lost (the RPO, CL-07).
2. **Acquire only an expired or released lease**, as `acquire` already does. The controller
   relies on this to never make two owners.
3. **Release on a failed restore and answer `5xx`**, so the controller tries the next task.
   A task that dies mid-restore can't release; its lease expires and the controller moves on
   to a fallback (see reconcile above).
4. A **stopped task's stale writes are fenced**: it can only write under `gen-{e}`, which the
   new owner (`gen-{e+1}`) never reads (CL-05).

### Testing it on AWS (the issue's "tested by killing a task")

With `adopt` deployed and `placementFailoverEnabled=true`:

```sh
# 1. Note a tenant's owner and epoch.
aws dynamodb get-item --region us-east-2 --table-name mtdb-dev-placement \
  --key '{"tenant_id": {"S": "acme-corp"}}' --consistent-read
# 2. Kill the task that owns it (no clean shutdown of the app is guaranteed).
aws ecs stop-task --region us-east-2 --cluster <cluster> --task <task id> --reason "CP-08 test"
# 3. Watch the run: it waits for the lease (about 30 s), then adopts.
aws stepfunctions list-executions --region us-east-2 \
  --state-machine-arn arn:aws:states:us-east-2:<account>:stateMachine:mtdb-dev-placement-failover
# 4. The item now names a running task, with epoch + 1, and queries for the tenant succeed.
```

A run can also be started by hand (it ignores the trigger's contents):

```sh
aws stepfunctions start-execution --region us-east-2 \
  --state-machine-arn arn:aws:states:us-east-2:<account>:stateMachine:mtdb-dev-placement-failover \
  --input '{"trigger": {"task_arn": "manual"}}'
```

## Deploy inputs

The same SSM parameters as the provision workflow (`/mtdb/dev/worker-cluster/vpc-id`,
`private-subnet-id`, `cluster-name`, `service-name`). Deploy order: WorkerClusterStack, then
ControlPlaneStack.

## Open questions to agree

1. **Endpoint names and bodies** for `drain` and `adopt` above (CL-10 / CL-06 owner).
2. **Weights.** Every tenant counts as 1. Weight by database size or request rate later?
3. **Concurrent provisions** can both pick the same least-loaded task (the count only changes
   once the lease exists). Fine at class scale, and the next rebalance evens it out.
4. **Schedule.** Every 10 minutes, 3 moves, gap 2: fine for now?
5. **Failover waits.** It waits out a stopped task's lease (up to 30 s + 3 s) rather than
   asking the task. Fine, or should a cleanly stopping task's release be relied on?
