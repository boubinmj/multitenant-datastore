# 2–3 minute demo

This guide covers what to set up beforehand, the script to follow, and what to avoid, for a short live demo of the datastore. The demo shows four things:

1. Tenants run SQL through one API.
2. Tenants can't see each other's data.
3. Each tenant's data is backed up to S3 with its own key.
4. Every request can be seen per tenant, as metrics and as a trace from the router to the worker.

Everything runs against the deployed dev stacks in us-east-2. Nothing is deployed during the demo.

## Conditions to set up beforehand

Get these done **at least 15 minutes before** the demo. Metrics take a few minutes to show up, and a redeploy needs time to settle.

| # | Condition | Why |
|---|---|---|
| 1 | Stacks are deployed in order: worker cluster → control plane → edge, and nothing is deployed after that | A worker redeploy replaces the task. Its tenants are unavailable (`503 TENANT_UNAVAILABLE`) until they're reassigned, which is manual until CP-07 exists |
| 2 | Two tenants are `ACTIVE`, e.g. `acme` and `globex`, each with a usage plan (`make edge-tenant-usage TENANT=...`) and one Cognito user in `tenant_user` with `custom:tenant_id` set | Two tenants are needed to show isolation |
| 3 | Each tenant has a little data already (see warm-up below) | Graphs and S3 are empty otherwise |
| 4 | Warm-up traffic ran for both tenants during the last 10–15 minutes | Gives the dashboard visible per-tenant lines and gives X-Ray traces to open |
| 5 | Two terminals are ready, one per tenant user, with `MTDS_API_URL`, `MTDS_USERNAME` and `MTDS_PASSWORD` exported, at the repo root with the venv active | No typing of credentials on screen |
| 6 | Browser tabs are open and signed in (list below), with the time range set to **Last 1 hour** | Switching tabs is faster than navigating |
| 7 | Tenant ids are lowercase letters, digits and `-`, short | Ids outside the allowed formats are rejected (`INVALID_TENANT_ID`) |

**Browser tabs, in demo order:**

1. Optional: the admin console (`make console` → http://localhost:5173), signed in as an admin. On stacks other than the shared dev ones, run `make console-config` first so the console signs in to the same deployment it calls (see the e2e runbook).
2. The CloudWatch dashboard (stack output `DashboardUrl`).
3. X-Ray → **Trace Map**.
4. S3 → the tenant bucket (`TenantBucketName`) → `tenants/acme/`.

**Warm-up.** Run this in each tenant's terminal about 15 minutes before the demo. It creates a table and then sends about 2 requests a second for 10 minutes, which is well under the default quota of 10 requests per second.

```bash
PYTHONPATH=sdk python -m mtds exec "create table if not exists notes (id integer primary key, body text)"
PYTHONPATH=sdk python - <<'EOF'
import os, time
from mtds import Client
db = Client.from_password(os.environ["MTDS_API_URL"], os.environ["MTDS_USERNAME"], os.environ["MTDS_PASSWORD"])
for i in range(1200):
    if i % 10 == 0:
        db.execute("insert into notes (body) values (?)", [f"warm-up {i}"])
    db.query("select count(*) from notes")
    time.sleep(0.5)
EOF
```

## Script (about 2½ minutes)

| Time | Show | Say / do |
|---|---|---|
| 0:00 | Nothing, or one architecture slide | "Each tenant gets its own SQLite database. Requests go through the API Gateway edge, then a router that finds the worker owning the tenant, then that worker." |
| 0:15 | Terminal A (`acme`) | `PYTHONPATH=sdk python -m mtds exec "insert into notes (body) values (?)" "hello from acme"`, then `PYTHONPATH=sdk python -m mtds query "select * from notes order by id desc limit 3"`. "The tenant comes from the login token; the client never names a tenant." |
| 0:45 | Terminal B (`globex`) | Run the same `query`. "Same table name, but globex only sees its own rows: it's a different database file, and the worker refuses anything the lease and tenant status don't allow." |
| 1:10 | S3 tab | Open `tenants/acme/gen-N/` and click an object → **Properties** → **Server-side encryption**. "Litestream ships every change here about once a second. Each epoch gets its own prefix, and the object is encrypted with acme's own KMS key." |
| 1:35 | Dashboard tab | Point at Latency p95 (router versus worker), DB size, replication lag (about 0) and lease time remaining (20–30 s). "One line per tenant. Lag stays at about 0 because uploads keep up with writes." |
| 2:05 | X-Ray Trace Map, then one trace | Click the `tenant-router` → `tenant-worker` edge, then open a recent trace. "One request: the router reads placement from DynamoDB, forwards to the owning worker, and the worker checks its lease and tenant status before running SQL. Each trace is annotated with the tenant id." |
| 2:30 | End | |

**Optional extras**, if there's time:

- **Throttling:** `PYTHONPATH=sdk python sdk/examples/burst.py` sends 30 queries back to back. The edge returns 429 and the SDK absorbs it with backoff.
- **Point-in-time restore:** `make cluster-pitr BUCKET=<TenantBucketName> TENANT=acme LIST=1` lists the generations and their time spans. Run it once while rehearsing, so the Docker image is already built and the live run takes seconds.

## Avoid during the demo

- **Any `cdk deploy` of the worker cluster** in the hour before. The new task starts without tenants, and they have to be reassigned (`POST /tenants/{id}`), which restores them from S3.
- **Bursts above the tenant's quota** (10 requests/s, burst 20 by default), except on purpose for the throttling extra.
- **A brand-new tenant created live,** unless you rehearsed it. Its first metrics take 1–3 minutes to appear, so its dashboard line won't be there yet.
- **Statements that run long.** Statements time out after 5 s, results are capped at 1,000 rows, and databases at 100 MiB.

## If something goes wrong

| Symptom | Likely cause | Fallback |
|---|---|---|
| `503 TENANT_UNAVAILABLE` | The worker task was replaced and the tenant isn't assigned | Show the screenshots from rehearsal, and explain that reassignment is CP-07 |
| `403 TENANT_NOT_ACTIVE` / `TENANT_NOT_PROVISIONED` | The tenant row isn't `ACTIVE`, or the tenant has no usage plan | Use the other tenant |
| Dashboard empty | Range too short, or no traffic in the last few minutes | Set the range to **Last 3 hours**, or run the warm-up for a minute |
| No traces | The X-Ray daemon sidecar isn't running | Check the ECS task's containers and the `xray` log stream; show a saved trace screenshot |
| The first CLI call is slow | Cognito login plus a cold connection | Run one query in each terminal just before starting |

## Rehearsal checklist (the day before)

- [ ] Run the whole script once against the deployed stacks, and time it.
- [ ] Take screenshots of the dashboard, a trace, and the S3 object's encryption properties, for the fallbacks.
- [ ] Run `make cluster-pitr ... LIST=1` once, so the Docker image is built.
- [ ] Note both tenants' usernames and passwords somewhere off screen.
- [ ] Confirm nobody on the team plans a deploy before the demo.
