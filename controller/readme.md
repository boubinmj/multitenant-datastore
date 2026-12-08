# Control Plane

CDK app in `controller/infra` (stack `ControlPlaneStack`, us-east-2).

- CP-02 tenants table (`mtdb-dev-tenants`): schema in [docs/interfaces/tenants-table.md](../docs/interfaces/tenants-table.md)
- CP-03 placement table (`mtdb-dev-placement`): schema and lease protocol in [docs/interfaces/placement-table.md](../docs/interfaces/placement-table.md)

```sh
make controller-test     # synth assertions, no AWS needed
make controller-diff     # what a deploy would change
make controller-deploy
```
