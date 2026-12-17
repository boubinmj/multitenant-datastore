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

Adopt (CL-06, POST /tenants/{id}/adopt): the placement controller's failover and rebalance
hand a tenant to this task at the epoch it read. Acquire only at that epoch (one conditional
write), restore gen-{epoch} (or the newest earlier generation with a full copy), replicate to
gen-{epoch+1}, and serve only once that generation's first full copy is in S3. While that runs
the tenant is "restoring": statements get 409 WRONG_OWNER and a repeat adopt gets 503.

Delete (CP-06, DELETE /tenants/{id}): once the control plane has marked a tenant DELETING,
drop everything this task has for it: stop Litestream (no final sync: the backups are being
deleted), release the lease, remove the files. Idempotent. POST /tenants/{id} and adopt refuse
a DELETING or DELETED tenant, so nothing takes it back on afterwards.

Migrations (CL-11, migrations.py): every task long-polls mtdb-dev-migrations-q. A job for a
tenant this task holds runs here; any other job is forwarded to the owner's
POST /tenants/{id}/migrate, and the message is deleted only once the job is done for good.
up.sql runs under the tenant lock, so statements wait for it, and a drain or shutdown that
starts meanwhile rolls it back (it's retried on the next owner) rather than letting it commit
after the final sync.

Errors use the edge format {"error": {code, message, request_id}} (errors.py), because the
router passes them through to clients unchanged. The router retries WRONG_OWNER itself.
"""

import http.client
import json
import logging
import os
import re
import shutil
import socket
import sqlite3
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app import metrics, tracing
from app.errors import api_error, install_error_handlers, request_id
from app.migrations import (
    ABANDONED,
    APPLIED,
    FAILED,
    BadJob,
    Callbacks,
    MigrationConsumer,
    MigrationInterrupted,
    MigrationJob,
    MigrationRejected,
    MigrationSource,
    Transient,
    apply_migration,
)
from app.placement import (
    EpochMismatch,
    Lease,
    LeaseConflict,
    LeaseLost,
    PlacementClient,
    get_placement_client,
)
from app.replication import ReplicationConfig, Replicator, db_files
from app.task_address import own_address
from app.tenants import ACTIVE, BEING_DELETED, TenantCatalog, get_tenant_catalog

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
# CL-11. A migration is capped well inside the queue's 5-minute visibility timeout, together
# with the forward hop, so a job never needs its visibility extended.
MIGRATION_TIMEOUT_SECONDS = float(os.environ.get("MIGRATION_TIMEOUT_SECONDS", "120"))
MIGRATION_FORWARD_TIMEOUT_SECONDS = 200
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

# CL-11: where up.sql comes from, and the Step Functions callbacks. None when no bucket is
# configured (local docker compose): /migrate then answers 503.
_migration_source: MigrationSource | None = None
_callbacks: Callbacks | None = None

# Tenants being drained right now (under _leases_guard). Their statements are refused, and
# the heartbeat renews their leases but leaves their replication to the drain.
_draining: set[str] = set()
# Tenants an adopt is restoring right now (under _leases_guard): the lease is held but the
# tenant isn't served yet. Like _draining, the heartbeat renews them but leaves replication
# to the adopt.
_restoring: set[str] = set()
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
    """False while the tenant is being drained or restored, or the task is shutting down."""
    if _shutting_down.is_set():
        return False
    with _leases_guard:
        return tenant_id not in _draining and tenant_id not in _restoring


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
            frozen = frozenset(_draining | _restoring)
        _replicator.reconcile(held_now, frozen=frozen)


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

    consumer_stop = threading.Event()
    start_migrations(replication_config, placement, catalog, consumer_stop)

    try:
        yield
    finally:
        # Take no new jobs. One already running is rolled back by the shutdown below.
        consumer_stop.set()
        # uvicorn has stopped listening and finished (or, past --timeout-graceful-shutdown,
        # abandoned) in-flight requests by now.
        shutdown(placement, stop_heartbeat)


_SQS_URL_REGION = re.compile(r"https://sqs\.([a-z0-9-]+)\.amazonaws\.com(\.cn)?/")


def migrations_region(queue_url: str | None, fallback: str | None) -> str | None:
    """Region for the SQS and Step Functions clients. The queue URL names it
    (https://sqs.{region}.amazonaws.com/...), and CP-11 runs in the queue's region. Without a
    URL: AWS_REGION, AWS_DEFAULT_REGION, then `fallback` (the bucket's region). Explicit,
    because the CDK doesn't set AWS_REGION for the worker container."""
    match = _SQS_URL_REGION.match(queue_url or "")
    if match:
        return match.group(1)
    return os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or fallback


def start_migrations(
    replication_config: ReplicationConfig | None,
    placement: PlacementClient,
    catalog: TenantCatalog,
    stop: threading.Event,
    *,
    client_factory=None,
) -> threading.Thread | None:
    """CL-11 setup: the up.sql source, the Step Functions callbacks and, if MIGRATIONS_QUEUE_URL
    is set, the queue consumer thread (returned). Migrations need the bucket.

    Never raises: anything going wrong here (no region, a bad URL) is logged at ERROR and
    leaves migrations off, so a migrations problem can't stop the worker from serving.
    """
    global _migration_source, _callbacks
    if replication_config is None:
        log.warning("TENANT_BUCKET_NAME not set: migrations are off")
        return None
    queue_url = os.environ.get("MIGRATIONS_QUEUE_URL") or None
    try:
        if client_factory is None:
            import boto3

            client_factory = boto3.client
        region = migrations_region(queue_url, replication_config.region)
        if region is None:
            raise RuntimeError("no region: set MIGRATIONS_QUEUE_URL, AWS_REGION or the bucket's")
        source = MigrationSource(
            client_factory("s3", region_name=replication_config.region or region),
            replication_config.bucket,
        )
        callbacks = Callbacks(client_factory("stepfunctions", region_name=region))
        consumer = None
        if queue_url:
            consumer = MigrationConsumer(
                client_factory("sqs", region_name=region),
                queue_url,
                lambda job: dispatch_migration(job, placement, catalog),
                callbacks,
            )
    except Exception:
        log.exception("setting up migrations failed: migrations are OFF on this task")
        return None

    _migration_source, _callbacks = source, callbacks
    if consumer is None:
        log.warning("MIGRATIONS_QUEUE_URL not set: not consuming migrations")
        return None
    thread = threading.Thread(target=consumer.run, args=(stop,), name="migrations", daemon=True)
    thread.start()
    log.info("consuming migrations from %s (%s)", queue_url, region)
    return thread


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
    catalog: TenantCatalog = Depends(get_tenant_catalog),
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

    A tenant that is DELETING or DELETED is refused (403 TENANT_NOT_ACTIVE), checked under the
    tenant lock: a provision still running when the delete arrived must not create a lease and
    a file after DELETE /tenants/{id} has dropped them.
    """
    path = _db_path(tenant_id)
    with _lock_for(tenant_id):
        try:
            _refuse_if_being_deleted(tenant_id, catalog)
        except _CatalogUnavailable:
            raise _error(503, "TENANTS_UNAVAILABLE", "cannot read the tenant's status") from None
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
    replication and serves the tenant again. The local file is kept; an adopt back onto this
    task (a rollback) restores from S3 anyway, which after a drain is just as complete.
    """
    _db_path(tenant_id)  # validates the ID
    lease = _held_lease(tenant_id)
    if lease is None or lease.epoch != body.epoch or not _locally_valid(lease, placement):
        raise _wrong_owner()
    with _leases_guard:
        if tenant_id in _restoring:
            raise _error(409, "TENANT_RESTORING", "the tenant is still being restored here")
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


# ---- delete (CP-06) ---------------------------------------------------------------------


class _CatalogUnavailable(Exception):
    """The tenants table couldn't be read."""


def _refuse_if_being_deleted(tenant_id: str, catalog: TenantCatalog) -> None:
    """403 TENANT_NOT_ACTIVE if the tenant is DELETING or DELETED. A tenant with no row yet is
    allowed (local docker compose assigns before writing one). Raises _CatalogUnavailable."""
    try:
        status = catalog.get_status(tenant_id)
    except Exception as exc:
        log.exception("reading the status of %s failed", tenant_id)
        raise _CatalogUnavailable() from exc
    if status in BEING_DELETED:
        raise _error(403, "TENANT_NOT_ACTIVE", f"tenant is {status}")


def _litestream_meta_dir(path: Path) -> Path:
    """Litestream's local working directory for a database: .{name}-litestream next to it."""
    return path.with_name(f".{path.name}-litestream")


@app.delete("/tenants/{tenant_id}")
def delete_tenant(
    tenant_id: str,
    placement: PlacementClient = Depends(get_placement_client),
    catalog: TenantCatalog = Depends(get_tenant_catalog),
) -> dict:
    """Drop everything this task has for a tenant being deleted (CP-06 ReleaseOnWorkers).

    1. Status must be DELETING or DELETED, else 409 TENANT_NOT_DELETING and nothing changes: a
       call for a live tenant must never wipe it. Tenants table unreachable: 503.
    2. Take the tenant lock, so a running statement, migration or drain finishes first.
    3. Drop the lease locally (stop renewing) and stop Litestream, without a final sync: the
       tenant's backups are about to be deleted.
    4. release(lease) in the placement table; the epoch stays. LeaseLost is fine (someone
       else's lease, or already gone).
    5. Remove {id}.db, -wal, -shm and Litestream's local directory.
    6. 200 {"tenant_id", "released", "removed"}. Idempotent: a task with nothing for the tenant
       answers 200 with both false.

    503 (retried by the workflow) while an adopt is restoring the tenant here, or if the
    release couldn't be written; the files are removed and the lease is no longer renewed
    either way, so it lapses within 30 s.
    """
    path = _db_path(tenant_id)
    try:
        status = catalog.get_status(tenant_id)
    except Exception:
        log.exception("reading the status of %s failed", tenant_id)
        raise _error(503, "TENANTS_UNAVAILABLE", "cannot read the tenant's status") from None
    if status not in BEING_DELETED:
        raise _error(
            409, "TENANT_NOT_DELETING",
            f"tenant is {status or 'not in the tenants table'}; only a DELETING tenant is dropped",
        )
    with _leases_guard:
        restoring = tenant_id in _restoring
    if restoring:
        # The adopt holds the tenant lock for the whole restore; don't wait that long.
        raise _error(503, "TENANT_RESTORING", "an adopt is restoring the tenant here; retry")

    with _lock_for(tenant_id):
        released = False
        release_failed = False
        lease = _held_lease(tenant_id)
        if lease is not None:
            _drop_lease(lease)  # stops renewing it, and stops its Litestream
            try:
                placement.release(lease)
                released = True
            except LeaseLost:
                pass  # not ours any more, or already released
            except Exception:
                log.exception("releasing %s failed; it lapses within %ss", tenant_id, LEASE_SECONDS)
                release_failed = True
        elif _replicator is not None:
            _replicator.stop(tenant_id)  # in case one outlived its lease
        _acquired_at.pop(tenant_id, None)
        _last_write.pop(tenant_id, None)

        removed = False
        for f in db_files(path):
            if f.exists():
                f.unlink(missing_ok=True)
                removed = True
        meta = _litestream_meta_dir(path)
        if meta.exists():
            shutil.rmtree(meta, ignore_errors=True)
            removed = True

    log.info("deleted %s here (released=%s, removed=%s)", tenant_id, released, removed)
    if release_failed:
        raise _error(
            503, "PLACEMENT_UNAVAILABLE",
            "files removed and replication stopped, but the lease release wasn't written; retry",
        )
    return {"tenant_id": tenant_id, "released": released, "removed": removed}


# ---- adopt (CL-06) ----------------------------------------------------------------------

# How long an adopt waits for its new generation's first full copy in S3 before giving up.
ADOPT_FULL_COPY_TIMEOUT_SECONDS = float(os.environ.get("ADOPT_FULL_COPY_TIMEOUT_SECONDS", "60"))


class AdoptRequest(BaseModel):
    from_epoch: int
    check_only: bool = False


def _lease_body(lease: Lease, **extra) -> dict:
    return {
        "tenant_id": lease.tenant_id,
        "epoch": lease.epoch,
        "owner_task": lease.owner_task,
        "owner_addr": lease.owner_addr,
        **extra,
    }


def _adopt_failed(message: str) -> HTTPException:
    # 500, never 503: the controller reads any 503 as "still restoring, holds the lease"
    # (move_tenant._adopt) and would wait for it, instead of rolling back or moving on.
    return _error(500, "ADOPT_FAILED", message)


def _check_adopted(tenant_id: str, placement: PlacementClient) -> dict:
    """check_only: report on a lease this task already holds; never acquire, restore or
    release. 200 serving, 503 still restoring, 409 WRONG_OWNER without a live lease."""
    lease = _held_lease(tenant_id)
    if lease is None or not _locally_valid(lease, placement):
        raise _wrong_owner()
    with _leases_guard:
        restoring = tenant_id in _restoring
    if restoring:
        raise _error(503, "TENANT_RESTORING", "the tenant is still being restored here")
    try:
        holds = placement.holds(lease)
    except Exception:
        log.exception("placement lookup failed checking %s", tenant_id)
        raise _adopt_failed("cannot verify tenant ownership") from None
    if not holds:
        _drop_lease(lease)
        raise _wrong_owner()
    if not _db_path(tenant_id).exists():
        raise _adopt_failed("this task holds the lease but has no file for the tenant")
    return _lease_body(lease)


@app.post("/tenants/{tenant_id}/adopt", response_model=None)
def adopt_tenant(
    tenant_id: str,
    body: AdoptRequest,
    request: Request,
    placement: PlacementClient = Depends(get_placement_client),
    catalog: TenantCatalog = Depends(get_tenant_catalog),
) -> dict | JSONResponse:
    """Take the tenant over at body.from_epoch (CP-07 rebalance, CP-08 failover).

    1. Already holding a live lease and serving: 200 with that lease (idempotent; the
       controller's rollback relies on it). Restoring it right now: 503.
    2. Acquire only if the epoch is still from_epoch (epoch becomes from_epoch + 1). A live
       lease elsewhere: 409 WRONG_OWNER. Free at another epoch: 409 EPOCH_MISMATCH with the
       current epoch at the top level of the body, as the controller reads it.
    3. Restore gen-{from_epoch}, or the newest earlier generation with a full copy. No backup
       at all: start empty. Generations but none restorable: fail.
    4. Replicate to gen-{from_epoch + 1} and serve only once its first full copy is in S3.
    5. 200 {"tenant_id", "epoch", "owner_task", "owner_addr", "restored_from"}.

    Any failure after the acquire releases the lease and answers 500 ADOPT_FAILED, so the
    controller rolls back or tries the next task. A call that outlives the controller's
    timeout keeps running and still ends with the tenant served or released.

    check_only: see _check_adopted.
    """
    path = _db_path(tenant_id)
    if body.check_only:
        return _check_adopted(tenant_id, placement)

    with _leases_guard:
        if tenant_id in _restoring:
            raise _error(503, "TENANT_RESTORING", "the tenant is still being restored here")
        _restoring.add(tenant_id)
    try:
        with _lock_for(tenant_id):
            # A tenant being deleted is never taken on (403: the controller moves on). Checked
            # under the lock, like POST /tenants/{id}, so it can't race DELETE /tenants/{id}.
            try:
                _refuse_if_being_deleted(tenant_id, catalog)
            except _CatalogUnavailable:
                raise _adopt_failed("cannot read the tenant's status") from None
            held = _held_lease(tenant_id)
            if held is not None and _locally_valid(held, placement):
                try:
                    holds = placement.holds(held)
                except Exception:
                    log.exception("placement lookup failed adopting %s", tenant_id)
                    raise _adopt_failed("cannot verify tenant ownership") from None
                if holds and path.exists():
                    return _lease_body(held, restored_from=None)
                # Held but unusable (no file), or no longer ours: start over below.
                if holds:
                    _give_up(held, placement)
                else:
                    _drop_lease(held)
            elif held is not None:
                _drop_lease(held)

            try:
                lease = placement.acquire_at(
                    tenant_id, TASK_ID, body.from_epoch, LEASE_SECONDS, owner_addr=WORKER_ADDR
                )
            except LeaseConflict:
                raise _wrong_owner() from None
            except EpochMismatch as exc:
                return JSONResponse(
                    status_code=409,
                    content={
                        "error": {
                            "code": "EPOCH_MISMATCH",
                            "message": f"the tenant is at epoch {exc.current}, not {body.from_epoch}",
                            "request_id": request_id(request),
                        },
                        "epoch": exc.current,
                    },
                )
            except Exception:
                log.exception("acquiring %s at epoch %s failed", tenant_id, body.from_epoch)
                raise _adopt_failed("cannot reach the placement table") from None

            # Before storing the lease, so nothing can replicate a stale file.
            _remove_db_files(path)
            _store_lease(lease)
            _acquired_at[tenant_id] = time.time()
            _last_write.pop(tenant_id, None)
            log.info("adopting %s at epoch %s (from %s)", tenant_id, lease.epoch, body.from_epoch)

            try:
                restored_from = None
                if _replicator is not None:
                    restored_from = _replicator.restore_for_adopt(tenant_id, body.from_epoch, path)
                if restored_from is None:
                    _create_empty(path)
                if _replicator is not None:
                    _replicator.start(lease)
                    if not _replicator.wait_for_full_copy(
                        tenant_id, lease.epoch, ADOPT_FULL_COPY_TIMEOUT_SECONDS
                    ):
                        raise RuntimeError(
                            f"no full copy in gen-{lease.epoch} after "
                            f"{ADOPT_FULL_COPY_TIMEOUT_SECONDS}s"
                        )
            except Exception as exc:
                log.exception("adopting %s at epoch %s failed", tenant_id, lease.epoch)
                _give_up(lease, placement)  # stops replication too
                raise _adopt_failed(f"adopt failed: {exc}") from None
            log.info("adopted %s at epoch %s (restored from %s)", tenant_id, lease.epoch,
                     f"gen-{restored_from}" if restored_from is not None else "nothing: empty")
            return _lease_body(lease, restored_from=restored_from)
    finally:
        with _leases_guard:
            _restoring.discard(tenant_id)


# ---- migrations (CL-11) ---------------------------------------------------------------


def _migration_result(job: MigrationJob, outcome: str, schema_ver: int | None = None) -> dict:
    return {
        "tenant_id": job.tenant_id,
        "version": job.version,
        "outcome": outcome,
        "schema_ver": schema_ver,
    }


def _fail_migration(job: MigrationJob, cause: str) -> dict:
    """A permanent failure: tell CP-11 now (CP-10 rule 5) and report the job done."""
    log.error("migration v%s of %s failed: %s", job.version, job.tenant_id, cause)
    if job.task_token:
        if _callbacks is None:
            raise Transient("no Step Functions client to report the failure with")
        if not _callbacks.fail(job.task_token, cause):
            log.warning("CP-11 had stopped waiting for v%s of %s", job.version, job.tenant_id)
    return _migration_result(job, FAILED)


def run_migration(job: MigrationJob, placement: PlacementClient, catalog: TenantCatalog) -> dict:
    """Run one migration job on this task, which must own the tenant.

    Returns {"tenant_id", "version", "outcome", "schema_ver"} when the job is done for good,
    so its message can be deleted: outcome `applied`, `already_applied`, `failed` (permanent,
    reported to CP-11) or `abandoned` (CP-11 had stopped waiting: nothing was applied).
    Raises an HTTPException when it should be retried: 409 WRONG_OWNER (not the owner, or the
    tenant is being handed off) or 503.
    """
    tenant_id = job.tenant_id
    path = _db_path(tenant_id)
    if _migration_source is None:
        raise _error(503, "MIGRATIONS_UNAVAILABLE", "this task has no migrations bucket")

    lease = _held_lease(tenant_id)
    if lease is None or not _locally_valid(lease, placement) or not _accepting(tenant_id):
        raise _wrong_owner()
    try:
        holds = placement.holds(lease)
        status = catalog.get_status(tenant_id)
    except Exception:
        log.exception("placement/tenants lookup failed for %s", tenant_id)
        raise _error(503, "PLACEMENT_UNAVAILABLE", "cannot verify tenant ownership") from None
    if not holds:
        _drop_lease(lease)
        raise _wrong_owner()

    try:
        # CP-10 rule 6: is anyone still waiting for this job? If not, apply nothing.
        if job.task_token:
            if _callbacks is None:
                raise Transient("no Step Functions client to check the task token with")
            if not _callbacks.alive(job.task_token):
                log.warning(
                    "dropping migration v%s of %s: CP-11 stopped waiting", job.version, tenant_id
                )
                return _migration_result(job, ABANDONED)

        if status in (None, "DELETING", "DELETED"):
            return _fail_migration(job, f"tenant is {status or 'not in the tenants table'}")
        if status not in (ACTIVE, "SUSPENDED"):
            raise Transient(f"tenant is {status}")  # PROVISIONING: not ready yet

        sql = _migration_source.fetch(job.sql_key)
        with _lock_for(tenant_id):
            if not _still_held(tenant_id, lease, placement):
                raise _wrong_owner()
            if not path.exists():
                raise Transient("this task owns the tenant but has no file for it")
            applied = apply_migration(
                path,
                job.version,
                sql,
                timeout_seconds=MIGRATION_TIMEOUT_SECONDS,
                max_db_bytes=MAX_DB_BYTES,
                should_stop=lambda: not _accepting(tenant_id),
            )
            if applied.outcome == APPLIED:
                _last_write[tenant_id] = time.time()
        log.info("migration v%s of %s: %s", job.version, tenant_id, applied.outcome)

        # After the commit. If this fails the message comes back, finds the file already at
        # the version, and repeats only this and the callback.
        try:
            catalog.record_schema_ver(tenant_id, applied.schema_ver)
        except Exception as exc:
            raise Transient(f"recording schema_ver failed: {exc}") from exc
        if job.task_token and not _callbacks.succeed(job.task_token, tenant_id, applied.schema_ver):
            log.error(
                "migration v%s of %s is applied, but CP-11 had stopped waiting for it",
                job.version, tenant_id,
            )
        return _migration_result(job, applied.outcome, applied.schema_ver)
    except MigrationRejected as exc:
        return _fail_migration(job, str(exc))
    except MigrationInterrupted:
        raise _wrong_owner() from None
    except Transient as exc:
        log.warning("migration v%s of %s will be retried: %s", job.version, tenant_id, exc)
        raise _error(503, "MIGRATION_RETRY", str(exc)) from None


def _forward_migration(addr: str, job: MigrationJob) -> dict:
    """POST the job to the owner's /migrate. Returns its result on 200, else raises."""
    host, _, port = addr.rpartition(":")
    conn = http.client.HTTPConnection(host, int(port), timeout=MIGRATION_FORWARD_TIMEOUT_SECONDS)
    try:
        conn.request(
            "POST",
            f"/tenants/{job.tenant_id}/migrate",
            body=json.dumps(job.to_dict()),
            headers={"content-type": "application/json"},
        )
        resp = conn.getresponse()
        body = resp.read()
    except (OSError, http.client.HTTPException) as exc:
        raise Transient(f"forwarding to {addr} failed: {exc}") from exc
    finally:
        conn.close()
    if resp.status != 200:
        raise Transient(f"owner {addr} answered {resp.status}: {body[:300]!r}")
    return json.loads(body)


def dispatch_migration(
    job: MigrationJob,
    placement: PlacementClient,
    catalog: TenantCatalog,
    forward=_forward_migration,
) -> dict:
    """The consumer's handler: run the job here if this task owns the tenant, else forward it
    to the owner (CP-10 rule 4), so a message is never bounced back to the queue just because
    another task received it. Raises when the message should be left for a retry."""
    lease = _held_lease(job.tenant_id)
    if lease is not None and _locally_valid(lease, placement):
        return run_migration(job, placement, catalog)
    owner = placement.get(job.tenant_id)
    if owner is None or owner.lease_until_ms < placement.now_ms() or not owner.owner_addr:
        raise Transient(f"{job.tenant_id} has no live owner (moving, or orphaned)")
    if owner.owner_task == TASK_ID:
        raise Transient(f"placement says this task owns {job.tenant_id}, but it holds no lease")
    return forward(owner.owner_addr, job)


class MigrateRequest(BaseModel):
    version: int
    sql_key: str
    task_token: str | None = None


@app.post("/tenants/{tenant_id}/migrate")
def migrate_tenant(
    tenant_id: str,
    body: MigrateRequest,
    placement: PlacementClient = Depends(get_placement_client),
    catalog: TenantCatalog = Depends(get_tenant_catalog),
) -> dict:
    """Run a migration job (CL-11) on the owner. Called by another task's queue consumer that
    received the job; not reachable through the router. 200 means done for good (see
    run_migration), anything else means retry."""
    _db_path(tenant_id)
    try:
        job = MigrationJob.parse({**body.model_dump(), "tenant_id": tenant_id})
    except BadJob as exc:
        raise _error(400, "INVALID_MIGRATION", str(exc)) from None
    return run_migration(job, placement, catalog)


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
