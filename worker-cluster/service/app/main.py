"""Worker HTTP API: run SQL statements against task-local SQLite files, one per tenant.

Guards on every /execute request, in order:

1. Tenant ID must match an allowlist. The file path is built only from that ID.
2. This task must hold the tenant's lease at the current epoch, else 409 WRONG_OWNER.
   Checked locally first (lease_until minus a safety margin, no network needed), then
   against DynamoDB (503 if unreachable), and again after taking the tenant lock.
3. Tenant status must be ACTIVE, else 403 TENANT_NOT_ACTIVE.
4. The file is opened with mode=rw, which never creates a file.
5. The SQLite authorizer denies ATTACH/DETACH, load_extension and any PRAGMA not on an
   introspection allowlist. No databases can be attached at all, which also blocks
   VACUUM INTO.
6. Limits: statement timeout, max rows returned, max database size.

Single writer per file: every statement on a tenant's file runs while holding that
tenant's lock, so only one statement touches a file at a time. This relies on
running exactly one server process (uvicorn --workers 1).

Assignment (POST /tenants/{id}): take the lease at a new epoch, restore the tenant's newest
backup from S3 or create an empty database, start replicating to gen-{epoch}, then serve.

Leases: this process remembers the leases it holds, and a background thread renews them.
The lease protocol is in placement.py. Each lease also records this task's address, so the
router (router.py) can find the owner.

Giving tenants up on purpose (CL-10): a move (POST /tenants/{id}/drain) or SIGTERM. Both
1. stop accepting statements (they get 409 WRONG_OWNER, which the router retries),
2. wait for the running statement (the tenant lock),
3. flush: Litestream's final sync of the WAL to gen-{epoch}, while the heartbeat keeps
   renewing the lease so nobody can take the tenant before the sync is in S3,
4. release the lease.
A drain whose flush fails keeps the tenant and serves it again. A shutdown releases anyway,
because the task's disk goes with it.

Errors use the edge format {"error": {code, message, request_id}} (errors.py), because the
router passes them through to clients unchanged. The router retries WRONG_OWNER itself.
"""

import logging
import os
import re
import socket
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from pydantic import BaseModel

from app import metrics, tracing
from app.errors import api_error, install_error_handlers
from app.placement import (
    Lease,
    LeaseConflict,
    LeaseLost,
    PlacementClient,
    get_placement_client,
)
from app.replication import ReplicationConfig, Replicator, db_files
from app.task_address import own_address
from app.tenants import ACTIVE, TenantCatalog, get_tenant_catalog

log = logging.getLogger("worker")
# uvicorn configures only its own loggers; this makes the worker's lease logs visible too.
logging.basicConfig(level=logging.INFO, format="%(levelname)s:     %(name)s: %(message)s")

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data/tenants"))
TENANT_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")

# Unique per process: ownership is per process, because the locks and files are.
TASK_ID = os.environ.get("WORKER_TASK_ID") or f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
# Must match the port uvicorn listens on (Dockerfile CMD).
WORKER_PORT = int(os.environ.get("WORKER_PORT", "8080"))
# ip:port the router uses to reach this task; set at startup (task_address.py).
WORKER_ADDR: str | None = None
LEASE_SECONDS = 30
RENEW_INTERVAL_SECONDS = 10
# Stop serving this long before our own view of lease_until, to allow for clock skew
# between this task and whoever decides the lease has expired.
LEASE_SAFETY_MARGIN_MS = 2000

BUSY_TIMEOUT_SECONDS = 5
STATEMENT_TIMEOUT_SECONDS = float(os.environ.get("STATEMENT_TIMEOUT_SECONDS", "5"))
MAX_ROWS = int(os.environ.get("MAX_ROWS", "1000"))
MAX_DB_BYTES = int(os.environ.get("MAX_DB_BYTES", str(100 * 1024 * 1024)))
MAX_SQL_LENGTH = 100_000
# Check the timeout every N SQLite VM instructions.
PROGRESS_STEPS = 1000


def _error(status: int, code: str, message: str) -> HTTPException:
    return api_error(status, code, message)


# ---- leases held by this process -------------------------------------------------

_leases: dict[str, Lease] = {}
_leases_guard = threading.Lock()
# For metrics (CL-14): when this task took each tenant, and its last write (Unix seconds).
_acquired_at: dict[str, float] = {}
_last_write: dict[str, float] = {}

# Litestream replication of owned tenants to S3. None when no bucket is configured
# (local docker compose, tests).
_replicator: Replicator | None = None

# Tenants being drained right now (under _leases_guard). Their statements are refused, and
# the heartbeat renews their leases but leaves their replication to the drain.
_draining: set[str] = set()
# Set once shutdown starts: every statement is refused from then on.
_shutting_down = threading.Event()


def _held_lease(tenant_id: str) -> Lease | None:
    with _leases_guard:
        return _leases.get(tenant_id)


def _store_lease(lease: Lease) -> None:
    with _leases_guard:
        _leases[lease.tenant_id] = lease


def _store_renewed(renewed: Lease) -> None:
    """Store a renewal only if we still hold that epoch. A renew that was in flight while
    the lease was dropped or released must not bring it back."""
    with _leases_guard:
        current = _leases.get(renewed.tenant_id)
        if current is not None and current.epoch == renewed.epoch:
            _leases[renewed.tenant_id] = renewed


def _drop_lease(lease: Lease) -> None:
    # By epoch, not the whole lease: the heartbeat may have stored a renewed copy of it.
    with _leases_guard:
        current = _leases.get(lease.tenant_id)
        dropped = current is not None and current.epoch == lease.epoch
        if dropped:
            del _leases[lease.tenant_id]
    # Not the owner any more: stop writing to S3 right away.
    if dropped and _replicator is not None:
        _replicator.stop(lease.tenant_id)


def _accepting(tenant_id: str) -> bool:
    """False while the tenant is being drained or the task is shutting down."""
    if _shutting_down.is_set():
        return False
    with _leases_guard:
        return tenant_id not in _draining


def _locally_valid(lease: Lease, placement: PlacementClient) -> bool:
    """Our own view: is the lease still safely inside lease_until? Needs no network."""
    return placement.now_ms() < lease.lease_until_ms - LEASE_SAFETY_MARGIN_MS


def _still_held(tenant_id: str, lease: Lease, placement: PlacementClient) -> bool:
    """Same owner and epoch as `lease`, and locally unexpired. Renewals may have replaced
    the stored lease with a later lease_until, so compare epochs, not whole leases."""
    current = _held_lease(tenant_id)
    return (
        current is not None
        and current.epoch == lease.epoch
        and _locally_valid(current, placement)
        and _accepting(tenant_id)
    )


def renew_all(placement: PlacementClient) -> None:
    """Renew every held lease once (conditional on owner + epoch).

    A failed renew drops the lease at once, so the tenant stops being served.
    """
    with _leases_guard:
        held = list(_leases.values())
    for lease in held:
        try:
            renewed = placement.renew(lease, LEASE_SECONDS)
        except LeaseLost:
            log.warning("lost lease on %s at epoch %s", lease.tenant_id, lease.epoch)
            _drop_lease(lease)
        except Exception:
            # Network trouble: keep the lease while it's still valid and retry next
            # round. Once it has expired, renew can't succeed anyway, so give it up.
            log.exception("renewing lease on %s failed", lease.tenant_id)
            if not _locally_valid(lease, placement):
                log.warning("lease on %s expired while renewals failed", lease.tenant_id)
                _drop_lease(lease)
        else:
            _store_renewed(renewed)

    # During shutdown the flush owns every process; don't restart what it just stopped.
    if _replicator is not None and not _shutting_down.is_set():
        # Restart crashed replicators, stop ones for tenants no longer held.
        with _leases_guard:
            held_now = dict(_leases)
            draining = frozenset(_draining)
        _replicator.reconcile(held_now, frozen=draining)


def emit_tenant_metrics(placement: PlacementClient) -> None:
    """Per held tenant, each heartbeat (CL-14): database size, lease age and time left, and
    replication lag (how long the newest write has waited for its upload to S3)."""
    with _leases_guard:
        held = list(_leases.values())
    now = time.time()
    for lease in held:
        tenant_id = lease.tenant_id
        values: dict[str, tuple[float, str]] = {
            "LeaseAgeSeconds": (round(now - _acquired_at.get(tenant_id, now), 1), "Seconds"),
            "LeaseRemainingSeconds": (
                round((lease.lease_until_ms - placement.now_ms()) / 1000, 1), "Seconds"
            ),
        }
        try:
            files = db_files(DATA_DIR / f"{tenant_id}.db")
            size = sum(f.stat().st_size for f in files if f.exists())
            values["DatabaseBytes"] = (size, "Bytes")
        except OSError:
            pass  # file replaced mid-check; next heartbeat
        if _replicator is not None:
            try:
                lag = _replicator.replication_lag(lease, _last_write.get(tenant_id), now)
                values["ReplicationLagSeconds"] = (round(lag, 1), "Seconds")
            except Exception:
                log.exception("measuring replication lag for %s failed", tenant_id)
        metrics.emit("mtdb/worker", {"TenantId": tenant_id}, values,
                     epoch=lease.epoch, task_id=TASK_ID)


def _heartbeat(placement: PlacementClient, stop: threading.Event) -> None:
    while not stop.wait(RENEW_INTERVAL_SECONDS):
        renew_all(placement)
        try:
            emit_tenant_metrics(placement)
        except Exception:
            # Metrics must never stop lease renewal.
            log.exception("emitting tenant metrics failed")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global WORKER_ADDR, _replicator
    # Fail at startup, not on the first request, if the tables aren't configured.
    placement = get_placement_client()
    catalog = get_tenant_catalog()
    if os.environ.get("CREATE_LOCAL_TABLES") == "1":
        from app.local_dev import create_local_tables

        create_local_tables(placement, catalog)

    replication_config = ReplicationConfig.from_env(DATA_DIR)
    if replication_config is None:
        log.warning("TENANT_BUCKET_NAME not set: tenant databases are NOT replicated to S3")
    else:
        _replicator = Replicator(replication_config, kms_key_for=catalog.kms_key_id)

    tracing.init("tenant-worker")
    WORKER_ADDR = own_address(WORKER_PORT)
    log.info("worker task id %s at %s", TASK_ID, WORKER_ADDR or "(no address: not routable)")
    stop = threading.Event()
    thread = threading.Thread(
        target=_heartbeat, args=(placement, stop), name="lease-heartbeat", daemon=True
    )
    thread.start()
    def stop_heartbeat() -> None:
        stop.set()
        thread.join(timeout=5)

    try:
        yield
    finally:
        # uvicorn has stopped listening and finished (or, past --timeout-graceful-shutdown,
        # abandoned) in-flight requests by now.
        shutdown(placement, stop_heartbeat)


def _flush(leases: list[Lease]) -> dict[str, bool]:
    if _replicator is None:
        return {lease.tenant_id: True for lease in leases}  # nothing replicates: nothing to flush
    return _replicator.flush(leases)


def _wait_for_statement(tenant_id: str) -> None:
    """Wait for a statement already running on the tenant. Call after refusing new ones:
    any statement that takes the lock later re-checks _accepting() and gives up."""
    lock = _lock_for(tenant_id)
    if lock.acquire(timeout=STATEMENT_TIMEOUT_SECONDS + 1):
        lock.release()
    else:
        log.error("a statement on %s is still running; flushing without waiting", tenant_id)


def shutdown(placement: PlacementClient, stop_heartbeat=lambda: None) -> dict[str, bool]:
    """SIGTERM path (CL-10): stop accepting, final sync of every tenant, then release.

    The heartbeat keeps renewing during the flush, so no lease can expire before its final
    sync is in S3. It is stopped before the releases. A tenant whose flush failed is released
    anyway (logged at ERROR): the local file dies with the task, so holding the lease would
    only delay the takeover. Returns {tenant_id: flushed}.
    """
    _shutting_down.set()
    with _leases_guard:
        tenant_ids = list(_leases)
    for tenant_id in tenant_ids:
        _wait_for_statement(tenant_id)

    with _leases_guard:
        held = list(_leases.values())
    flushed = _flush(held)
    stop_heartbeat()

    for lease in held:
        current = _held_lease(lease.tenant_id)
        if current is None or current.epoch != lease.epoch:
            continue  # lost during the flush; someone else owns it now
        if not flushed.get(lease.tenant_id):
            log.error(
                "releasing %s although its final sync failed: writes after its last "
                "successful sync are lost", lease.tenant_id
            )
        try:
            placement.release(current)
        except Exception:
            log.exception("releasing lease on %s failed; it expires on its own", lease.tenant_id)
        _drop_lease(current)

    if _replicator is not None:
        _replicator.stop_all()  # reap processes for leases lost earlier
    log.info("shutdown: released %d tenants (%d flushed)", len(held), sum(flushed.values()))
    return flushed


app = FastAPI(title="worker", lifespan=lifespan)
install_error_handlers(app)


# ---- per-tenant locks and files ----------------------------------------------------

_locks: dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


def _lock_for(tenant_id: str) -> threading.Lock:
    with _locks_guard:
        return _locks.setdefault(tenant_id, threading.Lock())


def _db_path(tenant_id: str) -> Path:
    # Strict allowlist so an ID can never point outside DATA_DIR.
    if not TENANT_ID.fullmatch(tenant_id):
        raise _error(400, "INVALID_TENANT_ID", "tenant id must match [A-Za-z0-9_-]{1,64}")
    return DATA_DIR / f"{tenant_id}.db"


def _open(path: Path, *, create: bool) -> sqlite3.Connection:
    # mode=rw fails if the file is missing instead of silently creating an empty one.
    mode = "rwc" if create else "rw"
    return sqlite3.connect(
        f"{path.resolve().as_uri()}?mode={mode}",
        uri=True,
        timeout=BUSY_TIMEOUT_SECONDS,
        isolation_level=None,  # autocommit: each request is its own transaction
    )


# ---- authorizer and limits ----------------------------------------------------------

# Read-only introspection. Everything else (journal_mode, writable_schema, ...) is denied.
_SAFE_PRAGMAS = frozenset(
    {"table_info", "table_xinfo", "table_list", "index_list", "index_info", "index_xinfo",
     "foreign_key_list"}
)
_SQLITE_FUNCTION = getattr(sqlite3, "SQLITE_FUNCTION", 31)


def _authorizer(action: int, arg1: str | None, arg2: str | None, *_rest) -> int:
    if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA:
        return sqlite3.SQLITE_OK if (arg1 or "").lower() in _SAFE_PRAGMAS else sqlite3.SQLITE_DENY
    # For SQLITE_FUNCTION, arg2 is the function name.
    if action == _SQLITE_FUNCTION and (arg2 or "").lower() == "load_extension":
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def _apply_limits(conn: sqlite3.Connection) -> None:
    # Runs before the authorizer is installed, so the service's own PRAGMAs are allowed.
    page_size = conn.execute("PRAGMA page_size").fetchone()[0]
    conn.execute(f"PRAGMA max_page_count = {max(1, MAX_DB_BYTES // page_size)}")
    # No attached databases at all: blocks ATTACH and VACUUM INTO (which attaches its target).
    conn.setlimit(sqlite3.SQLITE_LIMIT_ATTACHED, 0)
    conn.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, MAX_SQL_LENGTH)
    conn.set_authorizer(_authorizer)
    deadline = time.monotonic() + STATEMENT_TIMEOUT_SECONDS
    # A non-zero return interrupts the statement with SQLITE_INTERRUPT.
    conn.set_progress_handler(lambda: int(time.monotonic() > deadline), PROGRESS_STEPS)


# ---- request guard ------------------------------------------------------------------


def _wrong_owner() -> HTTPException:
    return _error(409, "WRONG_OWNER", "this task does not own the tenant")


def _guard(
    tenant_id: str, placement: PlacementClient, catalog: TenantCatalog
) -> tuple[Path, Lease]:
    path = _db_path(tenant_id)

    # Draining or shutting down: we're giving the tenant up, so the router should look again.
    if not _accepting(tenant_id):
        raise _wrong_owner()

    # Local check first: an expired lease is refused even if DynamoDB is unreachable.
    lease = _held_lease(tenant_id)
    if lease is None or not _locally_valid(lease, placement):
        if lease is not None:
            _drop_lease(lease)
        raise _wrong_owner()

    try:
        holds = placement.holds(lease)
        status = catalog.get_status(tenant_id)
    except Exception:
        # Can't confirm ownership, so don't serve. Not WRONG_OWNER: we may still own it.
        log.exception("placement/tenants lookup failed for %s", tenant_id)
        raise _error(503, "PLACEMENT_UNAVAILABLE", "cannot verify tenant ownership") from None

    if not holds:
        _drop_lease(lease)
        raise _wrong_owner()
    if status != ACTIVE:
        raise _error(403, "TENANT_NOT_ACTIVE", "tenant is not active")

    return path, lease


# ---- routes -----------------------------------------------------------------------


class Statement(BaseModel):
    sql: str
    params: list[Any] | dict[str, Any] = []


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "task_id": TASK_ID}


def _remove_db_files(path: Path) -> None:
    for f in db_files(path):
        f.unlink(missing_ok=True)


def _create_empty(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = _open(path, create=True)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    finally:
        conn.close()


def _give_up(lease: Lease, placement: PlacementClient) -> None:
    """Drop and release a lease we can't serve, so another attempt can take the tenant."""
    _drop_lease(lease)
    try:
        placement.release(lease)
    except Exception:
        # It expires on its own within LEASE_SECONDS.
        log.exception("releasing lease on %s failed", lease.tenant_id)


@app.post("/tenants/{tenant_id}", status_code=201)
def assign_tenant(
    tenant_id: str,
    placement: PlacementClient = Depends(get_placement_client),
) -> dict:
    """Assign the tenant to this task: take the lease, get its database ready, replicate, serve.

    Called for every assignment: by the provision workflow (CP-05 create_db) for a new tenant,
    and by the placement controller (CP-07, failover) to move a tenant here. Under the tenant
    lock, so /execute requests for it wait until the database is ready:

    1. Lease. Already holding a live lease with the file present: 409 TENANT_EXISTS (an earlier
       call got this far). Otherwise acquire at a new epoch (409 WRONG_OWNER if another task
       holds it). A file left from an older epoch is discarded: S3 is the source of truth.
    2. Database. Restore the newest earlier generation gen-{n < epoch} from S3 (snapshot +
       WAL) if one exists, else create an empty one. If a backup exists but can't be restored,
       release the lease and answer 503 RESTORE_FAILED: never serve an empty file instead.
    3. Start replicating to gen-{epoch}.
    """
    path = _db_path(tenant_id)
    with _lock_for(tenant_id):
        lease = _held_lease(tenant_id)
        if lease is not None and _locally_valid(lease, placement) and placement.holds(lease):
            if path.exists():
                raise _error(409, "TENANT_EXISTS", "tenant already exists on this task")
            # Owned, but the file is gone (an earlier attempt failed). Start over at a new
            # epoch, so the restore below can include this epoch's own backup.
            _give_up(lease, placement)
        elif lease is not None:
            _drop_lease(lease)

        try:
            lease = placement.acquire(tenant_id, TASK_ID, LEASE_SECONDS, owner_addr=WORKER_ADDR)
        except LeaseConflict:
            raise _error(409, "WRONG_OWNER", "another task owns the tenant") from None
        # Before storing the lease, so the heartbeat can't start replicating a stale file.
        _remove_db_files(path)
        _store_lease(lease)
        _acquired_at[tenant_id] = time.time()
        _last_write.pop(tenant_id, None)

        restored_from = None
        if _replicator is not None:
            try:
                restored_from = _replicator.restore(tenant_id, lease.epoch, path)
            except Exception:
                log.exception("restoring %s failed", tenant_id)
                _give_up(lease, placement)
                raise _error(
                    503, "RESTORE_FAILED", "the tenant's backup could not be restored"
                ) from None
        if restored_from is None:
            _create_empty(path)

        if _replicator is not None:
            _replicator.start(lease)
    return {
        "tenant_id": tenant_id,
        "owner_task": TASK_ID,
        "owner_addr": lease.owner_addr,
        "epoch": lease.epoch,
        "restored_from": restored_from,
    }


class DrainRequest(BaseModel):
    epoch: int


@app.post("/tenants/{tenant_id}/drain")
def drain_tenant(
    tenant_id: str,
    body: DrainRequest,
    placement: PlacementClient = Depends(get_placement_client),
) -> dict:
    """Give the tenant up for a move (CP-07 rebalance), fenced by the epoch the controller read.

    1. Not holding the lease at body.epoch: 409 WRONG_OWNER.
    2. Refuse new statements (409 WRONG_OWNER: the router retries the new owner).
    3. Take the tenant lock, so a running statement finishes first.
    4. Final WAL sync to gen-{epoch}: stop Litestream and wait for its shutdown sync.
    5. Release the lease; the epoch stays.
    6. 200 {"tenant_id", "epoch", "released": true}.

    Release is the last step, so any other answer means this task still owns the tenant: a
    failed flush (503 FLUSH_FAILED) or release (503 PLACEMENT_UNAVAILABLE) restarts
    replication and serves the tenant again. The local file is kept, so a rollback to this
    task (adopt, CL-06) can reuse it.
    """
    _db_path(tenant_id)  # validates the ID
    lease = _held_lease(tenant_id)
    if lease is None or lease.epoch != body.epoch or not _locally_valid(lease, placement):
        raise _wrong_owner()
    with _leases_guard:
        if tenant_id in _draining:
            raise _error(409, "DRAIN_IN_PROGRESS", "the tenant is already being drained")
        _draining.add(tenant_id)
    try:
        with _lock_for(tenant_id):
            lease = _held_lease(tenant_id)  # the heartbeat may have renewed it meanwhile
            if lease is None or lease.epoch != body.epoch or not _locally_valid(lease, placement):
                raise _wrong_owner()
            try:
                holds = placement.holds(lease)
            except Exception:
                log.exception("placement lookup failed draining %s", tenant_id)
                raise _error(503, "PLACEMENT_UNAVAILABLE", "cannot verify tenant ownership") from None
            if not holds:
                _drop_lease(lease)
                raise _wrong_owner()

            if not _flush([lease]).get(tenant_id):
                raise _error(
                    503, "FLUSH_FAILED",
                    "the final sync to S3 did not finish; this task still owns the tenant",
                )
            try:
                placement.release(lease)
            except LeaseLost:
                _drop_lease(lease)
                raise _wrong_owner() from None
            except Exception:
                log.exception("releasing %s failed after its flush", tenant_id)
                raise _error(
                    503, "PLACEMENT_UNAVAILABLE",
                    "could not release the lease; this task still owns the tenant",
                ) from None
            _drop_lease(lease)
            log.info("drained %s at epoch %s", tenant_id, lease.epoch)
    finally:
        with _leases_guard:
            _draining.discard(tenant_id)
        # Still the owner (the drain failed after its flush stopped Litestream): replicate
        # again now rather than at the next heartbeat.
        still = _held_lease(tenant_id)
        if still is not None and _replicator is not None:
            try:
                _replicator.start(still)
            except Exception:
                log.exception("restarting replication for %s failed; heartbeat retries", tenant_id)
    return {"tenant_id": tenant_id, "epoch": body.epoch, "released": True}


@app.post("/tenants/{tenant_id}/execute")
def execute(
    tenant_id: str,
    statement: Statement,
    request: Request,
    placement: PlacementClient = Depends(get_placement_client),
    catalog: TenantCatalog = Depends(get_tenant_catalog),
) -> dict:
    started = time.monotonic()
    status = 500
    try:
        with tracing.segment(
            "tenant-worker",
            request.headers.get(tracing.TRACE_HEADER),
            url=f"/tenants/{tenant_id}/execute",
            tenant_id=tenant_id,
        ):
            result = _execute(tenant_id, statement, placement, catalog)
        status = 200
        return result
    except Exception as exc:
        status = getattr(exc, "status_code", 500)
        raise
    finally:
        # Only for a valid tenant ID: dimensions must never come from arbitrary input.
        if TENANT_ID.fullmatch(tenant_id):
            metrics.emit("mtdb/worker", {"TenantId": tenant_id},
                         metrics.request_values(status, started), status=status)


def _execute(
    tenant_id: str, statement: Statement, placement: PlacementClient, catalog: TenantCatalog
) -> dict:
    path, lease = _guard(tenant_id, placement, catalog)
    with _lock_for(tenant_id):
        # The lease may have been lost while this request waited for the lock.
        if not _still_held(tenant_id, lease, placement):
            raise _wrong_owner()
        try:
            conn = _open(path, create=False)
        except sqlite3.OperationalError:
            raise _error(404, "TENANT_NOT_FOUND", "tenant has no database on this task") from None
        try:
            _apply_limits(conn)
            # sqlite3 rejects multiple statements in one execute() call.
            cursor = conn.execute(statement.sql, statement.params)
            columns = [col[0] for col in cursor.description] if cursor.description else []
            if cursor.description is None:
                # No result set: a write. Replication lag is measured from here.
                _last_write[tenant_id] = time.time()
            rows = cursor.fetchmany(MAX_ROWS + 1)
            if len(rows) > MAX_ROWS:
                raise _error(
                    400, "ROW_LIMIT", f"result has more than {MAX_ROWS} rows; add a LIMIT"
                )
            return {"columns": columns, "rows": rows, "rowcount": cursor.rowcount}
        except sqlite3.Error as exc:
            code = getattr(exc, "sqlite_errorcode", None)
            if code == sqlite3.SQLITE_INTERRUPT:
                raise _error(
                    408, "STATEMENT_TIMEOUT", f"statement ran over {STATEMENT_TIMEOUT_SECONDS}s"
                ) from exc
            if code == sqlite3.SQLITE_FULL:
                raise _error(413, "DB_SIZE_LIMIT", f"database would exceed {MAX_DB_BYTES} bytes") from exc
            raise _error(400, "SQL_ERROR", str(exc)) from exc
        finally:
            conn.close()
