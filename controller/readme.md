# Control Plane

CDK app in `controller/infra` (stack `ControlPlaneStack`, us-east-2).

- CP-02 tenants table (`mtdb-dev-tenants`): schema in [docs/interfaces/tenants-table.md](../docs/interfaces/tenants-table.md)
- CP-03 placement table (`mtdb-dev-placement`): schema and lease protocol in [docs/interfaces/placement-table.md](../docs/interfaces/placement-table.md)
- CP-04 tenant API Lambda (`mtdb-dev-tenant-api`): admin routes behind the edge, contract in [docs/interfaces/tenant-api.md](../docs/interfaces/tenant-api.md).
  Code in `infra/lambdas/tenant_api/handler.py`; ARN published to SSM at
  `/mtdb/dev/control-plane/tenant-api-lambda-arn`. Starts the `mtdb-dev-provision-tenant` and
  `mtdb-dev-delete-tenant` state machines. The delete one is a placeholder (it only flips the
  status) until CP-06.
- CP-05 provision workflow (`mtdb-dev-provision-tenant`): per-tenant KMS key, owner, `.db` on the
  owner, ACTIVE, rollback on failure. Steps and deploy order in
  [docs/interfaces/provision-workflow.md](../docs/interfaces/provision-workflow.md).
  Code in `infra/control_plane/provision_workflow.py` and `infra/lambdas/provision/`.
- CP-07 placement controller: assign (`mtdb-dev-placement-assign`, the provision workflow's
  PickOwner) and rebalance (`mtdb-dev-placement-rebalance`, drain on the old owner, adopt on the
  new one, epoch + 1). Contract and the worker endpoints it needs in
  [docs/interfaces/placement-controller.md](../docs/interfaces/placement-controller.md).
  Code in `infra/control_plane/placement_controller.py` and `infra/lambdas/placement/`. The
  10-minute schedule is off until the workers can drain; turn it on with
  `-c placementRebalanceEnabled=true`.

```sh
make controller-test     # synth assertions, no AWS needed
make controller-diff     # what a deploy would change
make controller-deploy
```
