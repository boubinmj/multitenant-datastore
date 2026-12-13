# Plan: first successful request end to end

What still has to happen before a tenant user can send SQL through the edge API and get rows
back, who owns each step, and in what order. Owners are by area: **edge** (identity + API
Gateway), **cluster** (worker cluster + tenant router), **control plane** (tenants table,
tenant API).

## The request path

```
client --> edge API (Cognito token, authorizer, usage plan)
       --> VPC link --> internal ALB :80 --> tenant router :8080
       --> worker that owns the tenant :8080 --> tenant's SQLite file
```

## Where things stand

| Piece | Status |
| --- | --- |
| Edge API, authorizer, usage plans (edge) | Built. Data routes return a mock until `dataPlane` is set in `edge/infra/cdk.json`. |
| Tenant router + internal ALB (cluster, CL-08) | Built. Looks up each tenant's owner in the placement table and forwards to it. Retries `WRONG_OWNER` itself; clients get `503 TENANT_UNAVAILABLE` instead. |
| Error format | Router and workers return `{"error": {"code", "message", "request_id"}}`, with `request_id` taken from `X-Request-Id`. |
| ALB values for the edge | Stack output `EdgeDataPlaneContext` of `WorkerClusterStack`: paste it into `edge/infra/cdk.json` as `dataPlane`. |
| Tenants table `mtdb-dev-tenants` | Built by the control plane (CP-02), along with `mtdb-dev-placement` (CP-03). The worker cluster imports both by name; its temporary tables are gone. Deploy the worker cluster first (it publishes the SSM parameters the control plane reads), then the control plane. |
| Creating a tenant's database | **Not reachable.** Only the worker's `POST /tenants/{id}` does it, and nothing outside the VPC can call it. |
| Tenant data surviving restarts | **No.** Databases live on the worker task's local disk; S3 backup (CL-07) is not merged. |

## Steps

### 0. Prove the wiring (cluster, then edge)

1. Cluster: run the tests (`pytest` in `worker-cluster/service` and `worker-cluster/infra`,
   `ruff check .`), then `make cluster-deploy`.
2. Cluster: send the `EdgeDataPlaneContext` output to edge.
3. Edge: paste it into `edge/infra/cdk.json` as `dataPlane`, then `make edge-deploy`.

Expected result: an admin can sign in, and a request through the data routes reaches the
router. Until step 1 is done, tenant users get `500 AUTHORIZER_ERROR`, and until step 3 is
done, the router answers `503 TENANT_UNAVAILABLE`. Both are expected at this point.

### 1. One tenants table (cluster; control plane later)

The authorizer and the workers must check tenant status in the **same** table. Two options:

- **(a)** Control plane merges the real `mtdb-dev-tenants` table; cluster points the worker
  at it with `Table.from_table_name` (see the comment in `worker_cluster_stack.py`).
- **(b)** Cluster renames its temporary tenants table to `mtdb-dev-tenants` now; it is
  swapped for the control plane's table later.

**Decision:** (a) if the control-plane table is ready, otherwise (b).

A tenant needs a row with `tenant_id`, `status: ACTIVE`, and optionally a `quota` map
(`requests_per_sec`, `burst`, `requests_per_day`).

### 2. Usage plan per tenant (edge)

Data routes require a usage plan, otherwise clients get `403 TENANT_NOT_PROVISIONED`. Once
the tenant's row exists:

```
make edge-tenant-usage TENANT=<tenant_id>
```

### 3. Make tenant creation reachable (cluster + edge)

Temporary path until the control plane's tenant API (CP-04) exists:

- **Cluster:** register the worker service in a second ALB target group, with a listener
  rule sending `POST /tenants/*` (create, not `/execute`) to it.
- **Edge:** one admin-only route, e.g. `POST /v1/admin/tenants/{tenant_id}/provision`,
  proxied over the existing VPC link to `/tenants/{tenant_id}`. The authorizer already
  keeps tenant users off admin routes.

When CP-04 exists, it does steps 1-3 for a tenant in one call (row, usage plan, database),
and the temporary edge route is removed.

Alternative that needs no edge change: ECS Exec into the worker task (cluster only). It needs
the `ssmmessages` VPC endpoint (~$7/month), which the cluster VPC deliberately leaves out,
so it is not the recommended path.

### 4. Keep data across restarts (cluster)

Merge the S3 backup work (CL-07). Until then, every worker redeploy or crash loses all tenant
databases, and each tenant has to be provisioned again (step 3).

### 5. End-to-end check (anyone)

1. Create a Cognito user in the `tenant_user` group with `custom:tenant_id = <tenant_id>`.
2. Provision the tenant (steps 1-3).
3. Get an access token, then call:
   - `POST /v1/exec` with `{"sql": "CREATE TABLE t (x INTEGER)"}`
   - `POST /v1/exec` with `{"sql": "INSERT INTO t VALUES (?)", "params": [1]}`
   - `POST /v1/query` with `{"sql": "SELECT x FROM t"}` and expect `{"rows": [[1]], ...}`

Worth turning into a script once it passes.

## Who does what

| Owner | Needed for the first request | Later |
| --- | --- | --- |
| Cluster | Step 0 deploy, step 1 (b) table rename, step 3 ALB create rule | Step 4 (CL-07), switch to the control-plane table |
| Edge | Step 0 paste `dataPlane`, step 2 usage plans, step 3 admin route | Remove the temporary route when CP-04 exists |
| Control plane | Nothing, if option 1 (b) is used | Real tenants table (CP-02), tenant API (CP-04), agree the lease rules in `placement.py` |

## Known limitations

- If the router task is down or unhealthy, the ALB returns its own HTML 502/503/504, which
  the edge passes through. Clients should treat a non-JSON 5xx as a generic server error.
- `/v1/batch` returns `501` from the edge: the workers have no batch endpoint yet.
- The router reaches a tenant's owner through the placement table's `owner_addr` (the owner's
  private `ip:port`, from ECS task metadata, written with each lease), not Cloud Map. Agreed
  with the control plane: `controller/infra/control_plane/placement_table.py` defines it.
