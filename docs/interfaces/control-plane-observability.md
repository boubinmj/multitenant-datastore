# Control-plane observability (CP-13)

Alarms, where they go, traces and the dashboard for `ControlPlaneStack` (us-east-2). Code in
`controller/infra/control_plane/observability.py` and
`controller/infra/lambdas/placement/owner_check.py`. The edge has its own page
([observability.md](observability.md), ID-11), and the per-tenant worker metrics are on the
CL-14 dashboard `WorkerClusterStack-tenants`.

| What | Where |
|---|---|
| Alarm topic | SNS `mtdb-dev-control-plane-alarms`, ARN in SSM `/mtdb/dev/control-plane/alarm-topic-arn` and stack output `AlarmTopicArn` |
| Dashboard | CloudWatch dashboard `mtdb-dev-control-plane` (stack output `DashboardUrl`) |
| Traces | X-Ray: every controller Lambda (active tracing) and all four state machines |
| Owner check | Lambda `mtdb-dev-placement-owner-check`, every minute, metric `mtdb/control-plane` `UnownedTenants` |

## Getting the alarms

Every alarm in the stack sends to the topic when it goes into ALARM and again when it is back
to OK. Nothing is subscribed by default. To get them by email:

```sh
make controller-deploy CDK_ARGS="-c alarmEmail=you@example.com"
```

AWS then sends a confirmation mail; nothing arrives until the link in it is clicked. The
context value has to be passed on every deploy (or put in `cdk.json`), or the next deploy
removes the subscription. Anyone can also subscribe by hand to the topic ARN from SSM.

## Alarms

| Alarm | Fires when | Window |
|---|---|---|
| `mtdb-dev-provision-tenant-failed`, `mtdb-dev-delete-tenant-failed`, `mtdb-dev-placement-rebalance-failed`, `mtdb-dev-placement-failover-failed` | an execution FAILED or TIMED_OUT | 1 in 5 min |
| `{function}-errors`, one per controller Lambda (10, incl. the owner check) | an invocation raised, timed out or was throttled | 1 in 5 min |
| `mtdb-dev-placement-failover-started` | a failover run started, i.e. a worker task stopped | 1 in 5 min |
| `mtdb-dev-unowned-tenants` | an ACTIVE or SUSPENDED tenant had no live lease | 5 min in a row |
| `mtdb-dev-replication-lag` | the worst tenant's replication lag was above 5 s | 2 min in a row |
| `mtdb-dev-migrations-dlq-depth`, `mtdb-dev-maintenance-dlq-depth` | a message is in a DLQ (CP-10, now with a target) | 1 in 5 min |

Lambdas, state machines and alarms are found by walking the stack, so one added later gets its
alarm and its notification without changes here.

What a Lambda error alarm means depends on the Lambda. The workflow steps retry some errors on
purpose (for example `NoWorkerAvailable` in `plan-failover` while ECS starts a new task), so an
`-errors` alarm with no matching `-failed` alarm usually healed itself. Look at the logs
(`/aws/lambda/{function}`) anyway.

The rebalance workflow has no "started" alarm: once its schedule is switched on it starts
every 10 minutes, and only a failed run needs a person. Its runs are on the dashboard.

### Unowned tenants

A tenant whose data lives on a worker task (status ACTIVE or SUSPENDED, the statuses failover
re-places) is **unowned** when its placement item is missing, was never acquired, was released,
or has a `lease_until` in the past. The router answers `503 TENANT_UNAVAILABLE` for it.

The owner check reads the tenants table's `ByStatus` index and scans the placement table every
minute, and writes one Embedded Metric Format line: `UnownedTenants` (a count, zero included)
plus the ids in an `unowned` field. It needs no CloudWatch permission and writes nothing.

A move (drain, then adopt) and a failover leave a tenant unowned for seconds up to a couple of
minutes, so the alarm waits for 5 one-minute datapoints in a row. Missing data counts as
breaching: the check reports every minute, so no data means the check is broken (its own
`-errors` alarm says why).

Runbook:

1. Which tenants:

   ```sh
   aws logs tail /aws/lambda/mtdb-dev-placement-owner-check --since 10m --region us-east-2 \
     --filter-pattern '{ $.UnownedTenants > 0 }'
   ```

2. Was a worker task stopped? `mtdb-dev-placement-failover-started` would have fired. While
   failover is switched off (`placementFailoverEnabled`), nobody re-places its tenants: start
   the failover workflow by hand once the workers have `adopt`, or restart the tenant through
   the worker by hand.
3. Is a failover or rebalance run still going? Step Functions console, the run's
   `still_orphaned` / `held_by_stopped` output.
4. A tenant stuck in a move (`adopt_pending`): see
   [placement-controller.md](placement-controller.md).

### Replication lag

The workers send `ReplicationLagSeconds` per tenant every 10 s (namespace `mtdb/worker`,
dimension `TenantId`, CL-14). Tenant ids aren't known at deploy time, so the alarm is a
Metrics Insights query over all of them:

```sql
SELECT MAX(ReplicationLagSeconds) FROM SCHEMA("mtdb/worker", TenantId)
```

Above 5 s for 2 minutes in a row is an alarm: a failover at that point would lose more than
5 s of writes. One slow upload is not. No data (no tenants, or the worker cluster is down) is
not breaching; a cluster that is down shows up as unowned tenants instead. Which tenant: the
"Replication lag" graph on the `WorkerClusterStack-tenants` dashboard.

## Dashboard `mtdb-dev-control-plane`

Rows, top to bottom: every alarm's state; workflow runs started and failed + timed out; workflow
run time p95 and Lambda errors; Lambda throttles and duration p95; tenants without a live owner
and the worst replication lag (with the 5 s line); work queue and DLQ depth.

## Traces

Every controller Lambda has X-Ray active tracing and every state machine has tracing on, so a
workflow run shows each Lambda step in one trace (X-Ray > Trace Map, or the run's "View trace"
link in the Step Functions console). `tests/test_observability.py` fails if a Lambda or state
machine is added without it.

## Cost

19 standard alarms (about $0.10 each a month, the Metrics Insights one $0.30), one dashboard
(the first three per account are free), 43,200 owner check runs a month (inside the Lambda free
tier), one custom metric, and SNS email.

## Switches

`alarmEmail` (CDK context) subscribes an address. CP-13 does not touch
`placementRebalanceEnabled` or `placementFailoverEnabled`; both stay off until the workers can
drain and adopt.
