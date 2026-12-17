"""Litestream replication: one `litestream replicate` child process per tenant this task owns.

Why one process per tenant: Litestream (v0.5) can't reload its config without a restart, and
its directory-watch mode uses one replica path and one KMS key for every database. Each
tenant here needs its own S3 path (tenants/{id}/gen-{epoch}/) and possibly its own KMS key,
so each tenant gets its own config file and process.

Desired state = the leases this task holds. The worker calls:
    start(lease)   after the tenant's file exists and this task owns it
    stop(tenant)   the moment the lease is lost (SIGTERM, no waiting)
    flush(leases)  before giving tenants up on purpose (drain, shutdown): SIGTERM and wait
                   for Litestream's final sync; reports per tenant whether it succeeded
    reconcile()    every heartbeat: restart crashed processes, reap stopped ones
    stop_all()     on shutdown, after flush: SIGTERM and reap anything left

KMS key for a tenant, first match wins:
    1. the tenant's own key from the tenants table (kms_key_for callback)
    2. ReplicationConfig.default_kms_key_id (LITESTREAM_DEFAULT_KMS_KEY_ID)
    3. none: the bucket's default encryption applies (aws/s3)

Restore (on assignment, before replication starts): restore(tenant, epoch, dest) finds the
newest generation below `epoch` that exists in S3 and runs restore_generation() on it.
Returns that generation, or None when the tenant has no backup yet (a new tenant).
restore_generation() and the listing helpers are also used by app.pitr (point-in-time
restore to a file) and app.verify_backups (nightly restore check).
"""

import json
import logging
import os
import re
import signal
import sqlite3
import subprocess
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import boto3

from app.placement import Lease

log = logging.getLogger("worker")

TENANTS_PREFIX = "tenants/"  # must match infra/worker_cluster/storage_layout.py
STOP_TIMEOUT_SECONDS = 35  # > Litestream's default 30s shutdown-sync-timeout
RESTORE_TIMEOUT_SECONDS = 300
_GENERATION = re.compile(r"gen-([0-9]+)/")


class RestoreFailed(Exception):
    """A backup exists but couldn't be restored. The tenant must not be served from scratch."""


def replica_path(tenant_id: str, epoch: int) -> str:
    """S3 key prefix for a tenant's generation. Same as storage_layout.generation_prefix."""
    return f"{TENANTS_PREFIX}{tenant_id}/gen-{epoch}"


def db_files(path: Path) -> list[Path]:
    """A SQLite database and its WAL-mode side files."""
    return [path, path.with_name(path.name + "-wal"), path.with_name(path.name + "-shm")]


# ---- backups in S3 (shared by the worker, app.pitr and app.verify_backups) ----------------


def list_tenants(s3: Any, bucket: str) -> list[str]:
    """Every tenant with at least one backup object, sorted."""
    found: list[str] = []
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=TENANTS_PREFIX, Delimiter="/"
    )
    for page in pages:
        for common in page.get("CommonPrefixes", []):
            found.append(common["Prefix"][len(TENANTS_PREFIX):].rstrip("/"))
    return sorted(found)


def list_generations(s3: Any, bucket: str, tenant_id: str) -> list[int]:
    """The tenant's generations in S3, oldest first. S3 only lists a prefix that has objects
    under it, so every generation returned has data."""
    prefix = f"{TENANTS_PREFIX}{tenant_id}/"
    found: list[int] = []
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, Delimiter="/"
    )
    for page in pages:
        for common in page.get("CommonPrefixes", []):
            match = _GENERATION.fullmatch(common["Prefix"][len(prefix):])
            if match:
                found.append(int(match.group(1)))
    return sorted(found)


# Litestream v0.5 S3 layout (s3/replica_client.go, superfly/ltx): every file of a generation
# is {gen path}/{level:04x}/{minTXID:016x}-{maxTXID:016x}.ltx; level 9 holds snapshots. A file
# with minTXID 1 holds every page of the database: the first upload of a database and every
# snapshot start at TXID 1 (ltx Header.IsSnapshot is MinTXID == 1). Restore plans start from
# such a file, so a generation with one is restorable on its own.
FULL_COPY_FILE = re.compile(r"[0-9a-f]{4}/0{15}1-[0-9a-f]{16}\.ltx")


def has_full_copy(s3: Any, bucket: str, tenant_id: str, generation: int) -> bool:
    """True if the generation has a file starting at TXID 1, i.e. it can be restored without
    any other generation (CL-06 "has a snapshot"). Listing order puts level 0000 first, so the
    first page usually answers."""
    prefix = f"{replica_path(tenant_id, generation)}/"
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    for page in pages:
        for obj in page.get("Contents", []):
            if FULL_COPY_FILE.fullmatch(obj["Key"][len(prefix):]):
                return True
    return False


def generation_span(s3: Any, bucket: str, tenant_id: str, generation: int) -> tuple[Any, Any]:
    """(first, last) LastModified of a generation's objects: roughly when it started being
    written and when it was last uploaded to."""
    times = []
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=f"{replica_path(tenant_id, generation)}/"
    )
    for page in pages:
        times.extend(obj["LastModified"] for obj in page.get("Contents", []))
    if not times:
        raise RestoreFailed(f"{replica_path(tenant_id, generation)} has no objects")
    return min(times), max(times)


def restore_generation(
    *,
    tenant_id: str,
    generation: int,
    dest: Path,
    bucket: str,
    region: str | None,
    config_dir: Path,
    binary: str = "litestream",
    timestamp: str | None = None,
    run: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> None:
    """`litestream restore` of one generation (snapshot + WAL) into `dest`, as of `timestamp`
    (RFC 3339) if given, else the latest. Writes a temp file next to `dest`, checks it, turns
    on WAL mode, then moves it into place. Raises RestoreFailed; `dest` is then untouched.

    Reads need no KMS setting: S3 decrypts SSE-KMS objects on GetObject.
    """
    tmp = dest.with_name(dest.name + ".restoring")
    for f in db_files(tmp):
        f.unlink(missing_ok=True)
    dest.parent.mkdir(parents=True, exist_ok=True)
    config_dir.mkdir(parents=True, exist_ok=True)
    config_path = config_dir / f"{tenant_id}.restore.yml"
    replica: dict = {"type": "s3", "bucket": bucket, "path": replica_path(tenant_id, generation)}
    if region:
        replica["region"] = region
    config_path.write_text(json.dumps({"dbs": [{"path": str(dest), "replica": replica}]}, indent=2))
    source = f"s3://{bucket}/{replica_path(tenant_id, generation)}"
    args = [binary, "restore", "-config", str(config_path), "-o", str(tmp)]
    if timestamp:
        args += ["-timestamp", timestamp]
    args.append(str(dest))
    log.info("restoring %s from %s%s", tenant_id, source, f" as of {timestamp}" if timestamp else "")
    try:
        try:
            result = run(args, capture_output=True, text=True, timeout=RESTORE_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            raise RestoreFailed(
                f"restoring {source} took over {RESTORE_TIMEOUT_SECONDS}s"
            ) from None
        if result.returncode != 0:
            detail = (result.stderr or result.stdout or "").strip()[-500:]
            raise RestoreFailed(f"litestream restore of {source} failed: {detail}")
        if not tmp.exists():
            raise RestoreFailed(f"litestream restore of {source} wrote no database")
        _check_and_enable_wal(tmp, source)
        os.replace(tmp, dest)
    finally:
        config_path.unlink(missing_ok=True)
        for f in db_files(tmp):
            f.unlink(missing_ok=True)
    log.info("restored %s from %s", tenant_id, source)


def _check_and_enable_wal(path: Path, source: str) -> None:
    try:
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=rw", uri=True)
        try:
            result = conn.execute("PRAGMA quick_check").fetchone()[0]
            if result != "ok":
                raise RestoreFailed(f"restored copy of {source} is corrupt: {result}")
            # Litestream needs WAL mode; closing checkpoints, so `path` stays one file.
            conn.execute("PRAGMA journal_mode=WAL")
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise RestoreFailed(f"restored copy of {source} can't be opened: {exc}") from exc


@dataclass(frozen=True)
class ReplicationConfig:
    bucket: str
    region: str | None
    config_dir: Path
    data_dir: Path
    binary: str = "litestream"
    sync_interval: str = "1s"
    default_kms_key_id: str | None = None

    @classmethod
    def from_env(cls, data_dir: Path) -> "ReplicationConfig | None":
        """None when TENANT_BUCKET_NAME isn't set (e.g. local docker compose): no replication."""
        bucket = os.environ.get("TENANT_BUCKET_NAME")
        if not bucket:
            return None
        return cls(
            bucket=bucket,
            region=os.environ.get("TENANT_BUCKET_REGION") or os.environ.get("AWS_REGION"),
            config_dir=Path(os.environ.get("LITESTREAM_CONFIG_DIR", "/data/litestream")),
            data_dir=data_dir,
            binary=os.environ.get("LITESTREAM_BIN", "litestream"),
            sync_interval=os.environ.get("LITESTREAM_SYNC_INTERVAL", "1s"),
            default_kms_key_id=os.environ.get("LITESTREAM_DEFAULT_KMS_KEY_ID") or None,
        )


@dataclass
class _Running:
    epoch: int
    proc: subprocess.Popen
    config_path: Path


@dataclass
class _Stopping:
    proc: subprocess.Popen
    deadline: float = field(default_factory=lambda: time.monotonic() + STOP_TIMEOUT_SECONDS)


class Replicator:
    def __init__(
        self,
        config: ReplicationConfig,
        *,
        kms_key_for: Callable[[str], str | None] = lambda _tenant: None,
        popen: Callable[..., subprocess.Popen] = subprocess.Popen,
        run: Callable[..., subprocess.CompletedProcess] = subprocess.run,
        s3_client: Any = None,
    ) -> None:
        self.config = config
        self._kms_key_for = kms_key_for
        self._popen = popen
        self._run = run
        self._s3_client = s3_client
        self._running: dict[str, _Running] = {}
        self._stopping: list[_Stopping] = []
        self._guard = threading.Lock()

    # ---- config -----------------------------------------------------------------

    def _kms_key(self, tenant_id: str) -> str | None:
        return self._kms_key_for(tenant_id) or self.config.default_kms_key_id

    def build_config(self, tenant_id: str, epoch: int) -> dict:
        replica: dict = {
            "type": "s3",
            "bucket": self.config.bucket,
            "path": replica_path(tenant_id, epoch),
            "sync-interval": self.config.sync_interval,
        }
        if self.config.region:
            replica["region"] = self.config.region
        key = self._kms_key(tenant_id)
        if key:
            # YAML key, not a URL parameter: Litestream ignores SSE params in a config url.
            replica["sse-kms-key-id"] = key
        return {
            "dbs": [
                {"path": str(self.config.data_dir / f"{tenant_id}.db"), "replica": replica}
            ]
        }

    def _write_config(self, tenant_id: str, epoch: int) -> Path:
        self.config.config_dir.mkdir(parents=True, exist_ok=True)
        path = self.config.config_dir / f"{tenant_id}.yml"
        # JSON is valid YAML, so no YAML library is needed.
        path.write_text(json.dumps(self.build_config(tenant_id, epoch), indent=2))
        return path

    # ---- restore ----------------------------------------------------------------

    @property
    def _s3(self) -> Any:
        if self._s3_client is None:
            self._s3_client = boto3.client("s3", region_name=self.config.region)
        return self._s3_client

    def latest_generation(self, tenant_id: str, before_epoch: int) -> int | None:
        """Newest gen-N in S3 with N < before_epoch, or None if the tenant has no backup."""
        generations = list_generations(self._s3, self.config.bucket, tenant_id)
        return max((g for g in generations if g < before_epoch), default=None)

    def restore(self, tenant_id: str, epoch: int, dest: Path) -> int | None:
        """Restore the tenant's newest earlier generation into `dest`.

        Returns the generation restored, or None if there is no backup (nothing is written).
        Raises RestoreFailed if a backup exists but can't be restored; `dest` is then untouched.
        """
        generation = self.latest_generation(tenant_id, epoch)
        if generation is None:
            return None
        restore_generation(
            tenant_id=tenant_id,
            generation=generation,
            dest=dest,
            bucket=self.config.bucket,
            region=self.config.region,
            config_dir=self.config.config_dir,
            binary=self.config.binary,
            run=self._run,
        )
        return generation

    # ---- adopt (CL-06) ----------------------------------------------------------

    def restorable_generation(self, tenant_id: str, from_epoch: int) -> int | None:
        """For an adopt at `from_epoch`: gen-{from_epoch} if it has a full copy, else the
        newest earlier generation that has one. A generation without one was never served
        (its owner serves only after its first full copy is uploaded), so skipping it loses
        nothing.

        None if the tenant has no backup at all (it never replicated: start empty). Raises
        RestoreFailed if generations exist but none can be restored: never start empty then.
        """
        generations = [
            g for g in list_generations(self._s3, self.config.bucket, tenant_id) if g <= from_epoch
        ]
        for generation in sorted(generations, reverse=True):
            if has_full_copy(self._s3, self.config.bucket, tenant_id, generation):
                return generation
        if generations:
            raise RestoreFailed(
                f"{tenant_id} has generations {generations} up to gen-{from_epoch}, "
                "but none with a full copy to restore from"
            )
        return None

    def restore_for_adopt(self, tenant_id: str, from_epoch: int, dest: Path) -> int | None:
        """Restore restorable_generation() into `dest`. Returns the generation, or None when
        there is no backup (nothing written). Raises RestoreFailed."""
        generation = self.restorable_generation(tenant_id, from_epoch)
        if generation is None:
            return None
        restore_generation(
            tenant_id=tenant_id,
            generation=generation,
            dest=dest,
            bucket=self.config.bucket,
            region=self.config.region,
            config_dir=self.config.config_dir,
            binary=self.config.binary,
            run=self._run,
        )
        return generation

    def wait_for_full_copy(
        self,
        tenant_id: str,
        generation: int,
        timeout: float,
        interval: float = 0.5,
        sleep: Callable[[float], None] = time.sleep,
    ) -> bool:
        """Poll S3 until the generation has a full copy (Litestream uploads one at startup, on
        its first sync and with its startup snapshot). False after `timeout` seconds."""
        deadline = time.monotonic() + timeout
        while True:
            if has_full_copy(self._s3, self.config.bucket, tenant_id, generation):
                return True
            if time.monotonic() >= deadline:
                return False
            sleep(interval)

    def replication_lag(
        self, lease: Lease, last_write: float | None, now: float | None = None
    ) -> float:
        """Seconds the newest local write (Unix time) has waited for upload to the lease's
        generation; 0 once an upload at or after it exists. S3 times are whole seconds, so an
        upload within a second of the write counts as covering it."""
        if last_write is None:
            return 0.0
        now = time.time() if now is None else now
        try:
            _, last_upload = generation_span(
                self._s3, self.config.bucket, lease.tenant_id, lease.epoch
            )
        except RestoreFailed:  # nothing uploaded to this generation yet
            return max(0.0, now - last_write)
        if last_upload.timestamp() + 1 >= last_write:
            return 0.0
        return max(0.0, now - last_write)

    # ---- lifecycle --------------------------------------------------------------

    def start(self, lease: Lease) -> None:
        """Replicate the tenant at the lease's epoch. No-op if already doing exactly that."""
        tenant_id = lease.tenant_id
        db = self.config.data_dir / f"{tenant_id}.db"
        with self._guard:
            current = self._running.get(tenant_id)
            if current and current.epoch == lease.epoch and current.proc.poll() is None:
                return
            if current:
                # New epoch, or the process died: replace it.
                self._signal_stop(self._running.pop(tenant_id))
            if not db.exists():
                log.warning("not replicating %s: %s does not exist", tenant_id, db)
                return
            config_path = self._write_config(tenant_id, lease.epoch)
            proc = self._popen([self.config.binary, "replicate", "-config", str(config_path)])
            self._running[tenant_id] = _Running(lease.epoch, proc, config_path)
        log.info(
            "replicating %s to s3://%s/%s",
            tenant_id,
            self.config.bucket,
            replica_path(tenant_id, lease.epoch),
        )

    def stop(self, tenant_id: str) -> None:
        """Stop replicating a tenant now. Doesn't wait; reconcile() reaps the process."""
        with self._guard:
            running = self._running.pop(tenant_id, None)
            if running:
                self._signal_stop(running)
        if running:
            log.info("stopped replicating %s (epoch %s)", tenant_id, running.epoch)

    def _signal_stop(self, running: _Running) -> None:
        if running.proc.poll() is None:
            running.proc.send_signal(signal.SIGTERM)
            self._stopping.append(_Stopping(running.proc))
        running.config_path.unlink(missing_ok=True)

    def reconcile(self, leases: dict[str, Lease], frozen: frozenset[str] = frozenset()) -> None:
        """Make running processes match `leases`: start missing or crashed ones, stop extras,
        and reap (or kill, past the deadline) processes that were told to stop.

        Tenants in `frozen` (being flushed by a drain) are left alone: not started, not
        stopped. The drain owns their process until it finishes."""
        with self._guard:
            extra = [t for t in self._running if t not in leases and t not in frozen]
            crashed = [
                t for t, r in self._running.items()
                if r.proc.poll() is not None and t not in frozen
            ]
        for tenant_id in extra:
            self.stop(tenant_id)
        for tenant_id in crashed:
            log.warning("litestream for %s exited; restarting", tenant_id)
        for lease in leases.values():
            if lease.tenant_id in frozen:
                continue
            try:
                self.start(lease)
            except Exception:
                # E.g. the KMS key lookup failed. Retried on the next heartbeat; one bad
                # tenant must not stop the others (or the heartbeat thread).
                log.exception("starting replication for %s failed", lease.tenant_id)
        self._reap()

    def _reap(self) -> None:
        with self._guard:
            still: list[_Stopping] = []
            for s in self._stopping:
                if s.proc.poll() is not None:
                    continue
                if time.monotonic() > s.deadline:
                    s.proc.kill()
                    continue
                still.append(s)
            self._stopping = still

    def flush(self, leases: list[Lease], timeout: float = STOP_TIMEOUT_SECONDS) -> dict[str, bool]:
        """Final sync of each tenant to its lease's gen-{epoch}, then stop replicating it.

        The caller must already have stopped writes to these tenants. For each lease: make
        sure a Litestream process is running at that epoch (a crashed one is restarted, so it
        uploads what it missed), SIGTERM it, and wait until `timeout` for all of them to exit.
        Litestream syncs the WAL to S3 when it gets SIGTERM and exits 0 once that's done.

        Returns {tenant_id: True} only for a process that exited 0. False means the newest
        writes may not be in S3: no process could be started, it was killed at the timeout,
        or it exited non-zero (including dying to the signal before Litestream handled it).
        """
        results: dict[str, bool] = {}
        procs: dict[str, subprocess.Popen] = {}
        for lease in leases:
            tenant_id = lease.tenant_id
            try:
                self.start(lease)
            except Exception:
                log.exception("starting litestream to flush %s failed", tenant_id)
                results[tenant_id] = False
                continue
            with self._guard:
                running = self._running.pop(tenant_id, None)
                if running is not None:
                    running.config_path.unlink(missing_ok=True)
                    if running.proc.poll() is None:
                        running.proc.send_signal(signal.SIGTERM)
            if running is None:
                # start() found no database file: nothing to flush, nothing to restore later.
                log.error("cannot flush %s: no database file", tenant_id)
                results[tenant_id] = False
                continue
            procs[tenant_id] = running.proc

        deadline = time.monotonic() + timeout
        for tenant_id, proc in procs.items():
            try:
                code = proc.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                code = None
            results[tenant_id] = code == 0
            if code == 0:
                log.info("flushed %s to S3", tenant_id)
            else:
                log.error(
                    "final sync of %s did not finish (%s): its newest writes may not be in S3",
                    tenant_id,
                    f"exit code {code}" if code is not None else f"killed after {timeout}s",
                )
        return results

    def stop_all(self, timeout: float = STOP_TIMEOUT_SECONDS) -> None:
        """Shutdown: SIGTERM everything and wait, so Litestream can do its final sync."""
        with self._guard:
            for running in self._running.values():
                self._signal_stop(running)
            self._running.clear()
            procs = [s.proc for s in self._stopping]
            self._stopping = []
        deadline = time.monotonic() + timeout
        for proc in procs:
            try:
                proc.wait(timeout=max(0.0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.kill()

    def running_epochs(self) -> dict[str, int]:
        with self._guard:
            return {t: r.epoch for t, r in self._running.items()}
