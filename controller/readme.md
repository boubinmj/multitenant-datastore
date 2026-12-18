# Control Plane

CDK app in `controller/infra` (stack `ControlPlaneStack`, us-east-2).

- CP-02 tenants table (`mtdb-dev-tenants`): schema in [docs/interfaces/tenants-table.md](../docs/interfaces/tenants-table.md)
- CP-03 placement table (`mtdb-dev-placement`): schema and lease protocol in [docs/interfaces/placement-table.md](../docs/interfaces/placement-table.md)
- CP-04 tenant API Lambda (`mtdb-dev-tenant-api`): admin routes behind the edge, contract in [docs/interfaces/tenant-api.md](../docs/interfaces/tenant-api.md).
  Code in `infra/lambdas/tenant_api/handler.py`; ARN published to SSM at
  `/mtdb/dev/control-plane/tenant-api-lambda-arn`. Starts the `mtdb-dev-provision-tenant` and
  `mtdb-dev-delete-tenant` state machines. Suspend / resume are plain status writes (no workflow).
- CP-05 provision workflow (`mtdb-dev-provision-tenant`): per-tenant KMS key, owner, `.db` on the
  owner, ACTIVE, rollback on failure. Steps and deploy order in
  [docs/interfaces/provision-workflow.md](../docs/interfaces/provision-workflow.md).
  Code in `infra/control_plane/provision_workflow.py` and `infra/lambdas/provision/`.
- CP-06 delete workflow (`mtdb-dev-delete-tenant`): drop the tenant on the workers
  (`DELETE /tenants/{id}`, not built on the workers yet: until it is, a delete stops there with
  the tenant still DELETING and its backups intact), delete `tenants/{id}/` in S3, schedule
  the KMS key for deletion, DELETED. Steps, the worker contract and how suspend works in
  [docs/interfaces/delete-workflow.md](../docs/interfaces/delete-workflow.md).
  Code in `infra/control_plane/delete_workflow.py` and `infra/lambdas/delete/`.
- CP-07 placement controller: assign (`mtdb-dev-placement-assign`, the provision workflow's
  PickOwner) and rebalance (`mtdb-dev-placement-rebalance`, drain on the old owner, adopt on the
  new one, epoch + 1). Contract and the worker endpoints it needs in
  [docs/interfaces/placement-controller.md](../docs/interfaces/placement-controller.md).
  Code in `infra/control_plane/placement_controller.py` and `infra/lambdas/placement/`. The
  10-minute schedule is off until the workers can drain; turn it on with
  `-c placementRebalanceEnabled=true`.
- CP-10 work queues: `mtdb-dev-migrations-q` (CP-11 -> CL-11) and `mtdb-dev-maintenance-q`
  (CP-12 -> CL-12), each with a DLQ (`-dlq`, after 5 receives, kept 14 days) and an alarm when
  the DLQ holds a message (`mtdb-dev-*-dlq-depth`). URLs and ARNs in SSM under
  `/mtdb/dev/control-plane/`. Message format, consumer rules and the DLQ runbook (migration jobs are retried
  through CP-11, never bulk redriven) in
  [docs/interfaces/work-queues.md](../docs/interfaces/work-queues.md).
  Code in `infra/control_plane/work_queues.py`. The migrations queue's producer is CP-11 and
  its consumer is CL-11. The maintenance queue has neither yet (CP-12, CL-12).
- CP-11 canary migration workflow (`mtdb-dev-migrate-tenants`). It uploads `up.sql` to
  `migrations/v{n}/` and sends one message per tenant at n-1 to the migrations queue, canary
  tenants first and then waves. It halts when a wave has too many failures and confirms
  `schema_ver` per tenant. Start it with `make controller-migrate VERSION=n SQL=path`. Input,
  output and what to do after a halt are in
  [docs/interfaces/migration-workflow.md](../docs/interfaces/migration-workflow.md).
  Code in `infra/control_plane/migration_workflow.py` and `infra/lambdas/migrate/`.
- CP-13 observability: X-Ray on every Lambda and state machine; alarms on failed or timed-out
  workflow runs, Lambda errors and throttles, failover runs, DLQ depth, tenants with no live
  owner for 5 minutes (`mtdb-dev-placement-owner-check`, every minute) and replication lag
  above 5 s. Every alarm notifies SNS `mtdb-dev-control-plane-alarms`; subscribe an email with
  `-c alarmEmail=you@example.com`. Dashboard `mtdb-dev-control-plane`. Alarm list and runbook in
  [docs/interfaces/control-plane-observability.md](../docs/interfaces/control-plane-observability.md).
  Code in `infra/control_plane/observability.py`.

End-to-end happy path (provision, SQL through the edge, suspend, resume, delete) against the
deployed stacks: `scripts/e2e_happy_path.py`, steps and expected results in
[docs/e2e-runbook.md](../docs/e2e-runbook.md). Switches, all off by default:
`placementRebalanceEnabled`, `placementFailoverEnabled`, `requireWorkerDelete`, `alarmEmail`
(CDK context).

```sh
make controller-test     # synth assertions, no AWS needed
make controller-diff     # what a deploy would change
make controller-deploy   # CDK_ARGS="-c ..." for the switches above
make controller-e2e      # needs MTDS_ADMIN_USERNAME / MTDS_ADMIN_PASSWORD
make controller-migrate VERSION=1 SQL=up.sql   # CP-11 rollout, canary first
```
