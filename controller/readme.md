# Control Plane

CDK app in `controller/infra` (stack `ControlPlaneStack`, us-east-2).

- CP-02 tenants table (`mtdb-dev-tenants`): schema in [docs/interfaces/tenants-table.md](../docs/interfaces/tenants-table.md)
- CP-03 placement table (`mtdb-dev-placement`): schema and lease protocol in [docs/interfaces/placement-table.md](../docs/interfaces/placement-table.md)
- CP-04 tenant API Lambda (`mtdb-dev-tenant-api`): admin routes behind the edge, contract in [docs/interfaces/tenant-api.md](../docs/interfaces/tenant-api.md).
  Code in `infra/lambdas/tenant_api/handler.py`; ARN published to SSM at
  `/mtdb/dev/control-plane/tenant-api-lambda-arn`. Starts the `mtdb-dev-provision-tenant` and
  `mtdb-dev-delete-tenant` state machines, which are placeholders (they only flip the status)
  until CP-05 and CP-06.

```sh
make controller-test     # synth assertions, no AWS needed
make controller-diff     # what a deploy would change
make controller-deploy
```
