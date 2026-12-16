# Placement table and lease protocol (CP-03)

Which worker task owns each tenant, under which epoch, and until when. The table is owned by
the control plane and defined in `controller/infra/control_plane/placement_table.py`
(`ControlPlaneStack`). The lease helpers are `PlacementClient` in
`worker-cluster/service/app/placement.py`.

**Status: PROPOSED.** Needs the control plane (Vaishnavi) and the cluster owner to agree.
Open questions are at the end.

| | |
|---|---|
| Table name | `mtdb-dev-placement` (us-east-2) |
| Partition key | `tenant_id` (String) |
| Sort key | none |
| Billing | on demand (`PAY_PER_REQUEST`) |
| Point-in-time recovery | on |
| On `cdk destroy` | table is kept (`RETAIN`): epochs must never go back |
| Indexes | none |
| Stack outputs | `PlacementTableName`, `PlacementTableArn` |

## Item

| Attribute | Type | Present | Meaning |
|---|---|---|---|
| `tenant_id` | S | always | Partition key, same id as the tenants table |
| `owner_task` | S | while owned | Owning task's ID |
| `epoch` | N | after the first acquire | +1 on every acquire. Never decreases, never reset. Names the `gen-{epoch}` prefix in S3 |
| `lease_until` | N | while owned | Lease expiry, Unix time in **milliseconds** |
| `owner_addr` | S | while owned, if given | Owner's `ip:port`, used by the tenant router (CL-08) |

Example (owned):

```json
{"tenant_id": "acme-corp", "owner_task": "3f9c2e1a7b", "epoch": 4,
 "lease_until": 1796760000000, "owner_addr": "10.0.1.23:8080"}
```

Example (released): `{"tenant_id": "acme-corp", "epoch": 4}`

Items are never deleted, not even when a tenant is deleted. A deleted item would restart the
epoch at 1, and a new owner could then write into an old `gen-1/` prefix.

## Operations

All writes are conditional `UpdateItem` calls, so two tasks can never both own a tenant.
`now` is the caller's clock in ms.

| Operation | Condition | Update | On condition failure |
|---|---|---|---|
| `acquire(tenant, task, addr)` | `attribute_not_exists(owner_task) OR lease_until < :now` | `SET owner_task, lease_until = now + 30 s, owner_addr` (or `REMOVE owner_addr`), `ADD epoch 1` | `LeaseConflict` |
| `renew(lease)` | `owner_task = :me AND epoch = :epoch AND lease_until >= :now` | `SET lease_until = now + 30 s` | `LeaseLost` |
| `release(lease)` | `owner_task = :me AND epoch = :epoch` | `REMOVE owner_task, lease_until, owner_addr` (keeps `epoch`) | `LeaseLost` |
| `get(tenant)` | strongly consistent `GetItem` | | `None` if not owned |
| `holds(lease)` | `get()` returns the same owner and epoch, and `lease_until >= now` | | `False` |

So the epoch changes on every owner change, and only then: a renewal keeps it, a release
keeps it, and the next acquire (by anyone, even the same task) bumps it.

## Timing

| Setting | Value | Where |
|---|---|---|
| Lease length | 30 s | `LEASE_SECONDS` (placement_table.py, worker main.py), `DEFAULT_LEASE_SECONDS` (placement.py) |
| Renew every | 10 s | `RENEW_INTERVAL_SECONDS` (worker main.py) |
| Owner stops serving | 2 s before its own `lease_until` | `LEASE_SAFETY_MARGIN_MS` (worker main.py) |

Two renewals in a row can fail before the lease runs out. A task that loses its lease stops
serving the tenant at once (`409 WRONG_OWNER`). A task that shuts down cleanly releases its
leases, so another task can take over without waiting 30 s.

## Rules for each party

- **Worker tasks** acquire, renew and release, and check `holds()` (or the local lease minus
  the safety margin) before every statement. They write only under `gen-{epoch}` of the
  lease they hold.
- **Tenant router** only reads (`GetItem`). It forwards to `owner_addr` only while
  `lease_until` is in the future, and otherwise returns `503 TENANT_UNAVAILABLE` after a
  short retry.
- **Control plane** reads `owner_task` for the tenant API (CP-04). It never edits an item
  by hand and never deletes one. The placement controller (CP-07) only reads it; it moves a
  tenant by asking the workers to drain and adopt ([placement-controller.md](placement-controller.md)).

## Why this is safe

- Two tasks can't both acquire: the condition and the `ADD epoch` happen in one atomic write.
- A stale owner (paused, partitioned) can't renew or release: its epoch no longer matches.
- A stale owner that is still mid-statement can still write locally, but under the old
  `gen-{epoch}` prefix, which the new owner never reads (fencing, CL-05).

## Open questions to agree

1. **Who acquires?** Today the worker acquires on `POST /tenants/{id}` (a stand-in). Should a
   control-plane placement controller assign tenants instead, or do workers keep claiming
   them?
   *Proposed in CP-07 ([placement-controller.md](placement-controller.md)):* the controller
   chooses, the workers keep making every lease write, and a worker acquires only when told
   to (`POST /tenants/{id}` from provisioning, `adopt` from a move).
2. **`owner_addr`** was added by the cluster for the router. Keep it in the protocol?
3. **Clock skew.** Expiry is judged by each caller's own clock, so this relies on clocks
   within ~2 s (the safety margin). Fargate tasks sync with Amazon Time Sync, so this
   should hold. Agree, or switch to a longer margin?
4. **Finding a dead task's tenants.** No index today, so finding every tenant a task owns
   needs a `Scan`. The failover sweep (CP-08) scans the whole table on each task stop, which
   also finds leases a task released on a clean shutdown (an index on `owner_task` would
   not). Fine at class scale; revisit if the table grows large.
5. **Lease and renew times** (30 s / 10 s): fine for now?
