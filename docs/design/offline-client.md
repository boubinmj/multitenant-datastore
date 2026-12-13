# Offline client: design note (ID-12, P2)

**Status:** proposal, for review by Vaishnavi (control plane) and Matt (worker)
**Owner:** Khushi · **Depends on:** ID-09 (SDK, done), CL-03 (query service, done), ID-05 (edge → data plane)

## Goal

A tenant app keeps working while offline, against a local SQLite copy. Writes made offline are
recorded in a change log and replayed to the server when the connection returns, **exactly once**.
The server stays the source of truth.

Out of scope: multi-device merge or CRDTs, offline DDL, and large datasets (the prototype assumes
small tables).

## Client side (`sdk/mtds/offline.py`, built on the ID-09 SDK)

    OfflineClient(client, tenant_id, tables=["notes", ...])
      .query(sql, params)    -> local SQLite (always)
      .execute(sql, params)  -> local SQLite + change log, in ONE local transaction
      .sync()                -> push pending ops, then refresh cached tables
      .online                -> False after a network error / 503; probed again on next call

Local file `~/.mtds/<tenant_id>.db` holds the app tables plus:

    CREATE TABLE _mtds_changelog (
      seq         INTEGER PRIMARY KEY AUTOINCREMENT,  -- replay order
      op_id       TEXT NOT NULL UNIQUE,               -- uuid4, idempotency key
      sql         TEXT NOT NULL,
      params      TEXT NOT NULL,                      -- JSON
      schema_ver  INTEGER NOT NULL,                   -- schema the op was written against
      status      TEXT NOT NULL DEFAULT 'pending',    -- pending | synced | failed
      error       TEXT,
      created_at  TEXT NOT NULL
    );

Rules:
- Only `INSERT` / `UPDATE` / `DELETE` are allowed offline. DDL raises `OfflineNotAllowed`.
- Statements must be deterministic (no `random()` or `datetime('now')` in SQL). The app passes
  values as params, so replaying gives the same result.

## Sync protocol

### 1. Push: `POST /v1/sync` (new edge route, tenant from the token as usual)

    { "client_id": "laptop-7f3a", "schema_ver": 3,
      "ops": [ {"op_id": "uuid", "sql": "INSERT ...", "params": [..]}, ... ] }   // max 50 per call

The worker applies ops **in order**, each in its own transaction, together with a dedupe row:

    BEGIN;
    INSERT INTO _mtds_applied_ops (op_id, applied_at) VALUES (?, ?);   -- PK on op_id
    <op sql>;
    COMMIT;

If the `op_id` already exists, the op was applied before (for example, the client crashed before
marking it synced), so it is reported as `duplicate` and skipped. That gives **exactly-once** replay.

Response: per-op results, in order:

    { "results": [ {"op_id": "...", "status": "applied"},
                   {"op_id": "...", "status": "duplicate"},
                   {"op_id": "...", "status": "failed",
                    "error": {"code": "SQL_ERROR", "message": "..."}} ] }

The client marks `applied` / `duplicate` as `synced`. A `failed` op is marked `failed` and shown
to the app. Replay **stops at the first failure**, so later ops that may depend on it are not
applied out of order.

### 2. Refresh

After pushing, the client re-reads each cached table with `/v1/query` (`SELECT * FROM t`) and
replaces the local copy. That is simple, and fine for small tables. Later option: download a
snapshot of the tenant DB from Litestream's S3 replica (CL-07).

### Conflicts

Last writer wins at operation level: offline ops are applied on top of whatever the server has
now. No automatic merge. If an op no longer makes sense (constraint violation, missing row), it
fails visibly instead of being silently dropped.

### Schema versions

Each op carries the `schema_ver` it was written against. If the tenant's current `schema_ver`
(from `mtdb-dev-tenants`) is different, `/v1/sync` returns **409 `SCHEMA_CHANGED`** without
applying anything. The client then refreshes, and the app decides what to do with its pending ops.

## Who does what

| Part | Owner |
|---|---|
| `OfflineClient`, change log, sync loop, tests | Khushi (ID-12) |
| `/v1/sync` edge route (auth, validation, throttling, forwarding) | Khushi (after ID-05) |
| Apply ops + `_mtds_applied_ops` table on the data plane | Matt (small endpoint next to `/execute`) |
| `schema_ver` check for the tenant | Vaishnavi (source of `schema_ver`) |

## Questions for review

1. **Vaishnavi:** is `schema_ver` in `mtdb-dev-tenants` the right place to check, and should the
   check happen at the edge (authorizer context) or on the data plane?
2. **Vaishnavi:** should `_mtds_applied_ops` be created by tenant provisioning (CP-05), or lazily
   on the first sync?
3. **Matt:** is a `POST /tenants/{id}/sync` endpoint next to `/execute` OK, or should the edge
   turn a sync into repeated `/execute` calls? (That isn't atomic with the dedupe row, so it
   weakens exactly-once.)
4. Max ops per sync call: 50 (same as `/v1/batch`)?

## Prototype plan (once agreed)

1. `OfflineClient` + change log + unit tests with a fake transport: offline writes, reconnect,
   duplicate replay, stop at first failure, schema mismatch.
2. Demo script: write while "offline" (unreachable API URL), reconnect, `sync()`, then show the
   rows from another client.
3. Live end-to-end once ID-05 is wired and the data-plane endpoint exists.
