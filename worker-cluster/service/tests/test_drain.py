"""CL-10: giving tenants up on purpose, by a move (POST /tenants/{id}/drain) or SIGTERM
(main.shutdown). Stop accepting, flush the WAL to S3, release the lease, and lose no write
that was acknowledged.

The durability tests at the bottom run real `litestream replicate` processes, faked by
tests/fake_litestream.py (no Litestream binary needed): threads keep writing through the API
while the drain or shutdown happens, and afterwards every acknowledged row must be in the
uploaded copy.
"""

import itertools
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import boto3
import pytest

from app import main
from app.placement import Lease, LeaseConflict
from app.replication import ReplicationConfig, Replicator, replica_path

BUCKET = "tenant-bucket"
REGION = "us-east-2"
FAKE_LITESTREAM = Path(__file__).with_name("fake_litestream.py")


# ---- a stand-in replicator for the API tests ------------------------------------------


class StubReplicator:
    """Records calls. `on_flush` runs inside flush(), i.e. while the drain or shutdown is
    waiting for the final sync; it returns the flush results (default: all succeeded)."""

    def __init__(self):
        self.calls: list[tuple] = []
        self.on_flush = None

    def flush(self, leases):
        self.calls.append(("flush", [(lease.tenant_id, lease.epoch) for lease in leases]))
        if self.on_flush is not None:
            return self.on_flush(leases)
        return {lease.tenant_id: True for lease in leases}

    def start(self, lease):
        self.calls.append(("start", lease.tenant_id, lease.epoch))

    def stop(self, tenant_id):
        self.calls.append(("stop", tenant_id))

    def reconcile(self, leases, frozen=frozenset()):
        self.calls.append(("reconcile", sorted(leases), sorted(frozen)))

    def stop_all(self):
        self.calls.append(("stop_all",))

    def restore(self, tenant_id, epoch, dest):
        return None

    def names(self):
        return [call[0] for call in self.calls]


@pytest.fixture
def stub(client, monkeypatch):
    replicator = StubReplicator()
    monkeypatch.setattr(main, "_replicator", replicator)
    return replicator


@pytest.fixture
def acme(client, provision, stub):
    """A provisioned, ACTIVE tenant with a table, at epoch 1."""
    assert provision("acme").status_code == 201
    assert execute(client, "CREATE TABLE t (id INTEGER PRIMARY KEY)").status_code == 200
    stub.calls.clear()
    return "acme"


def execute(client, sql, params=(), tenant="acme"):
    return client.post(f"/tenants/{tenant}/execute", json={"sql": sql, "params": list(params)})


def drain(client, epoch, tenant="acme"):
    return client.post(f"/tenants/{tenant}/drain", json={"epoch": epoch})


def code(resp):
    return resp.json()["error"]["code"]


# ---- drain ------------------------------------------------------------------------------


def test_drain_flushes_then_releases_keeping_epoch(client, acme, stub, placement):
    resp = drain(client, 1)

    assert resp.status_code == 200
    assert resp.json() == {"tenant_id": "acme", "epoch": 1, "released": True}
    assert stub.calls[0] == ("flush", [("acme", 1)])
    assert "start" not in stub.names()  # not replicating any more
    assert placement.get("acme") is None  # released
    # The epoch stays, so the target's adopt acquires at e+1.
    assert placement.acquire("acme", "task-target").epoch == 2


def test_drained_tenant_is_wrong_owner(client, acme):
    drain(client, 1)
    resp = execute(client, "SELECT 1")
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"


def test_drain_is_fenced_by_epoch(client, acme, stub, placement):
    resp = drain(client, 7)
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"
    assert stub.calls == []
    assert placement.get("acme").owner_task == "task-under-test"
    assert execute(client, "SELECT 1").status_code == 200


def test_repeated_drain_is_wrong_owner(client, acme, stub):
    assert drain(client, 1).status_code == 200
    resp = drain(client, 1)
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"
    assert stub.names().count("flush") == 1


def test_drain_of_unknown_tenant_is_wrong_owner(client, stub):
    assert drain(client, 1, tenant="nobody").status_code == 409


def test_drain_needs_an_epoch(client, acme):
    resp = client.post("/tenants/acme/drain", json={})
    assert resp.status_code == 400 and code(resp) == "INVALID_REQUEST"


def test_drain_validates_tenant_id(client):
    resp = client.post("/tenants/bad.id/drain", json={"epoch": 1})
    assert resp.status_code == 400 and code(resp) == "INVALID_TENANT_ID"


def test_drain_after_takeover_is_wrong_owner(client, acme, placement, clock, ddb):
    # Someone else took the tenant (CL-05 fencing); our local copy hasn't noticed yet.
    ddb.update_item(
        TableName="placement",
        Key={"tenant_id": {"S": "acme"}},
        UpdateExpression="SET owner_task = :o",
        ExpressionAttributeValues={":o": {"S": "task-other"}},
    )
    resp = drain(client, 1)
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"
    assert main._held_lease("acme") is None


def test_statements_are_refused_during_the_flush(client, acme, stub):
    seen = []

    def during_flush(leases):
        # A request arriving mid-drain: refused at once, not queued behind the tenant lock.
        seen.append(execute(client, "INSERT INTO t VALUES (1)"))
        return {lease.tenant_id: True for lease in leases}

    stub.on_flush = during_flush
    assert drain(client, 1).status_code == 200
    [resp] = seen
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"


def test_drain_waits_for_the_running_statement(client, acme, stub):
    """The flush must not start while a statement holds the tenant lock, or a write could
    commit after the final sync."""
    order = []
    lock = main._lock_for("acme")
    lock.acquire()  # a statement is running
    stub.on_flush = lambda leases: order.append("flush") or {"acme": True}

    result = {}
    drainer = threading.Thread(target=lambda: result.update(resp=drain(client, 1)))
    drainer.start()
    time.sleep(0.3)
    order.append("statement done")
    lock.release()
    drainer.join(timeout=5)

    assert result["resp"].status_code == 200
    assert order == ["statement done", "flush"]


def test_failed_flush_keeps_and_serves_the_tenant(client, acme, stub, placement):
    stub.on_flush = lambda leases: {"acme": False}

    resp = drain(client, 1)

    assert resp.status_code == 503 and code(resp) == "FLUSH_FAILED"
    assert placement.get("acme").owner_task == "task-under-test"  # not released
    assert stub.calls[-1] == ("start", "acme", 1)  # replication restarted at once
    assert execute(client, "INSERT INTO t VALUES (1)").status_code == 200


def test_failed_release_keeps_and_serves_the_tenant(client, acme, stub, placement, monkeypatch):
    def unreachable(_lease):
        raise RuntimeError("dynamodb unreachable")

    monkeypatch.setattr(placement, "release", unreachable)

    resp = drain(client, 1)

    assert resp.status_code == 503 and code(resp) == "PLACEMENT_UNAVAILABLE"
    assert stub.calls[-1] == ("start", "acme", 1)
    assert execute(client, "SELECT 1").status_code == 200


def test_concurrent_drain_is_refused(client, acme, stub):
    seen = []
    stub.on_flush = lambda leases: seen.append(drain(client, 1)) or {"acme": True}

    assert drain(client, 1).status_code == 200
    [resp] = seen
    assert resp.status_code == 409 and code(resp) == "DRAIN_IN_PROGRESS"


def test_heartbeat_renews_but_leaves_a_draining_tenants_replication_alone(
    client, acme, stub, placement, clock
):
    def during_flush(leases):
        clock.advance(25_000)  # a slow final sync: most of the lease used up
        main.renew_all(placement)
        return {"acme": True}

    stub.on_flush = during_flush
    assert drain(client, 1).status_code == 200
    assert ("reconcile", ["acme"], ["acme"]) in stub.calls  # acme frozen
    assert "start" not in stub.names()


def test_drain_frees_the_lease_for_the_target(client, acme, placement):
    with pytest.raises(LeaseConflict):
        placement.acquire("acme", "task-target")
    drain(client, 1)
    assert placement.acquire("acme", "task-target").owner_task == "task-target"


# ---- lease bookkeeping -------------------------------------------------------------------


def test_late_renewal_does_not_resurrect_a_dropped_lease():
    lease = Lease("acme", "task-under-test", 3, 10**12)
    main._leases.clear()
    main._store_lease(lease)
    main._drop_lease(lease)
    main._store_renewed(Lease("acme", "task-under-test", 3, 10**12 + 1))
    assert main._held_lease("acme") is None
    main._leases.clear()


def test_drop_matches_a_renewed_copy_of_the_same_epoch(client):
    lease = Lease("acme", "task-under-test", 3, 10**12)
    main._store_lease(lease)
    main._store_renewed(Lease("acme", "task-under-test", 3, 10**12 + 5000))
    main._drop_lease(lease)  # the caller still has the pre-renewal copy
    assert main._held_lease("acme") is None


# ---- shutdown (SIGTERM) ------------------------------------------------------------------


def test_shutdown_flushes_every_tenant_then_releases(client, provision, stub, placement):
    provision("acme")
    provision("globex")
    stub.calls.clear()
    order = []
    stub.on_flush = lambda leases: order.append(("flush", placement.get("acme") is not None)) or {
        lease.tenant_id: True for lease in leases
    }

    flushed = main.shutdown(placement, stop_heartbeat=lambda: order.append(("heartbeat stopped",)))

    assert flushed == {"acme": True, "globex": True}
    # Leases were still held during the flush; the heartbeat stopped after it, before release.
    assert order == [("flush", True), ("heartbeat stopped",)]
    assert placement.get("acme") is None and placement.get("globex") is None
    assert stub.names()[-1] == "stop_all"


def test_shutdown_stops_accepting(client, acme, stub, placement):
    main.shutdown(placement)
    resp = execute(client, "SELECT 1")
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"


def test_statement_arriving_during_shutdown_flush_is_refused(client, acme, stub, placement):
    seen = []
    stub.on_flush = lambda leases: seen.append(execute(client, "INSERT INTO t VALUES (1)")) or {
        "acme": True
    }
    main.shutdown(placement)
    assert seen[0].status_code == 409


def test_shutdown_keeps_leases_alive_through_a_slow_flush(client, acme, stub, placement, clock):
    """The heartbeat runs during the flush, so the lease can't expire and be taken by another
    task before the final sync is in S3 (that task would restore without the newest writes)."""

    def slow_flush(leases):
        for _ in range(4):  # 40 s: longer than a whole lease
            clock.advance(main.RENEW_INTERVAL_SECONDS * 1000)
            main.renew_all(placement)
            with pytest.raises(LeaseConflict):
                placement.acquire("acme", "task-other")
        return {"acme": True}

    stub.on_flush = slow_flush
    main.shutdown(placement)
    assert placement.get("acme") is None  # released by us, not expired
    # During shutdown the heartbeat doesn't restart replication the flush just stopped.
    assert "reconcile" not in stub.names() and "start" not in stub.names()


def test_shutdown_releases_even_when_a_flush_fails(client, acme, stub, placement, caplog):
    stub.on_flush = lambda leases: {"acme": False}
    assert main.shutdown(placement) == {"acme": False}
    assert placement.get("acme") is None
    assert "final sync failed" in caplog.text


def test_shutdown_skips_a_lease_lost_during_the_flush(client, acme, stub, placement, clock):
    def lose_it(leases):
        clock.advance(main.LEASE_SECONDS * 1000 + 1)
        placement.acquire("acme", "task-other")
        main.renew_all(placement)  # finds it lost and drops it
        return {"acme": True}

    stub.on_flush = lose_it
    main.shutdown(placement)
    assert placement.get("acme").owner_task == "task-other"


def test_shutdown_without_replication_still_releases(client, provision, placement, monkeypatch):
    monkeypatch.setattr(main, "_replicator", None)
    provision("acme")
    assert main.shutdown(placement) == {"acme": True}
    assert placement.get("acme") is None


# ---- Replicator.flush with a fake process launcher -----------------------------------------


class Proc:
    def __init__(self, args, exit_code=0, hangs=False):
        self.args = args
        self.returncode = None
        self.signals = []
        self.exit_code = exit_code
        self.hangs = hangs
        self.killed = False

    def poll(self):
        return self.returncode

    def send_signal(self, sig):
        self.signals.append(sig)

    def wait(self, timeout=None):
        if self.killed:
            return self.returncode
        if self.hangs:
            raise subprocess.TimeoutExpired(self.args, timeout)
        self.returncode = self.exit_code
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9


class Launcher:
    def __init__(self, **proc_kwargs):
        self.procs = []
        self.proc_kwargs = proc_kwargs

    def __call__(self, args):
        proc = Proc(args, **self.proc_kwargs)
        self.procs.append(proc)
        return proc


def make_replicator(tmp_path, launcher):
    data = tmp_path / "data"
    data.mkdir(exist_ok=True)
    config = ReplicationConfig(
        bucket=BUCKET, region=REGION, config_dir=tmp_path / "ls", data_dir=data
    )
    return Replicator(config, popen=launcher), data


def lease_for(tenant="acme", epoch=1):
    return Lease(tenant, "task-a", epoch, 10**12)


def test_flush_sigterms_and_waits_for_a_clean_exit(tmp_path):
    launcher = Launcher()
    r, data = make_replicator(tmp_path, launcher)
    (data / "acme.db").touch()
    r.start(lease_for())
    [proc] = launcher.procs
    config_file = Path(proc.args[3])

    assert r.flush([lease_for()]) == {"acme": True}
    assert proc.signals == [signal.SIGTERM]
    assert r.running_epochs() == {}
    assert not config_file.exists()


def test_flush_reports_a_nonzero_exit(tmp_path):
    r, data = make_replicator(tmp_path, Launcher(exit_code=1))
    (data / "acme.db").touch()
    r.start(lease_for())
    assert r.flush([lease_for()]) == {"acme": False}


def test_flush_kills_a_process_that_does_not_finish(tmp_path):
    launcher = Launcher(hangs=True)
    r, data = make_replicator(tmp_path, launcher)
    (data / "acme.db").touch()
    r.start(lease_for())
    assert r.flush([lease_for()], timeout=0.01) == {"acme": False}
    assert launcher.procs[0].killed


def test_flush_restarts_a_crashed_process_so_it_uploads_what_it_missed(tmp_path):
    launcher = Launcher()
    r, data = make_replicator(tmp_path, launcher)
    (data / "acme.db").touch()
    r.start(lease_for())
    launcher.procs[0].returncode = 1  # crashed

    assert r.flush([lease_for()]) == {"acme": True}
    assert len(launcher.procs) == 2
    assert launcher.procs[1].signals == [signal.SIGTERM]


def test_flush_starts_replication_that_was_never_running(tmp_path):
    launcher = Launcher()
    r, data = make_replicator(tmp_path, launcher)
    (data / "acme.db").touch()
    assert r.flush([lease_for()]) == {"acme": True}
    assert len(launcher.procs) == 1


def test_flush_without_a_database_file_fails(tmp_path):
    r, _data = make_replicator(tmp_path, Launcher())
    assert r.flush([lease_for()]) == {"acme": False}


def test_flush_fails_when_replication_cannot_start(tmp_path):
    def broken_key_lookup(_tenant):
        raise RuntimeError("tenants table unreachable")

    data = tmp_path / "data"
    data.mkdir()
    (data / "acme.db").touch()
    config = ReplicationConfig(bucket=BUCKET, region=REGION, config_dir=tmp_path / "ls", data_dir=data)
    r = Replicator(config, popen=Launcher(), kms_key_for=broken_key_lookup)
    assert r.flush([lease_for()]) == {"acme": False}


def test_reconcile_leaves_frozen_tenants_alone(tmp_path):
    launcher = Launcher()
    r, data = make_replicator(tmp_path, launcher)
    (data / "acme.db").touch()
    (data / "globex.db").touch()
    r.start(lease_for("acme"))
    launcher.procs[0].returncode = 1  # crashed, but frozen: not restarted
    r.reconcile({"globex": lease_for("globex")}, frozen=frozenset({"acme"}))

    assert r.running_epochs() == {"acme": 1, "globex": 1}  # acme neither stopped nor replaced
    assert len(launcher.procs) == 2


# ---- durability: real processes, concurrent writers, nothing acknowledged is lost ----------


@pytest.fixture
def durable(client, provision, monkeypatch, tmp_path, ddb):
    """The worker with real (fake-Litestream) replication processes. Litestream syncs only at
    startup and on SIGTERM here, so every row that reaches "S3" got there by the final sync."""
    s3_dir = tmp_path / "s3"
    monkeypatch.setenv("FAKE_S3_DIR", str(s3_dir))
    monkeypatch.setenv("FAKE_SYNC_INTERVAL", "3600")
    binary = tmp_path / "litestream"
    binary.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{FAKE_LITESTREAM}" "$@"\n')
    binary.chmod(0o755)

    data = tmp_path / "tenants"
    data.mkdir()
    monkeypatch.setattr(main, "DATA_DIR", data)
    s3 = boto3.client("s3", region_name=REGION)  # empty: assignment finds no backup to restore
    s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    config = ReplicationConfig(
        bucket=BUCKET, region=REGION, config_dir=tmp_path / "ls", data_dir=data, binary=str(binary)
    )
    replicator = Replicator(config, s3_client=s3)
    monkeypatch.setattr(main, "_replicator", replicator)

    def replica(tenant, epoch):
        return s3_dir / BUCKET / replica_path(tenant, epoch) / "db.sqlite"

    def setup(tenant):
        assert provision(tenant).status_code == 201
        assert execute(client, "CREATE TABLE t (id INTEGER PRIMARY KEY)", tenant=tenant).status_code == 200
        deadline = time.monotonic() + 10
        while not replica(tenant, 1).exists():  # the process is up and handles SIGTERM
            assert time.monotonic() < deadline, "fake litestream never started"
            time.sleep(0.02)

    yield client, replicator, replica, setup
    replicator.stop_all(timeout=5)


def uploaded_ids(path: Path) -> set[int]:
    conn = sqlite3.connect(path)
    try:
        return {row[0] for row in conn.execute("SELECT id FROM t")}
    except sqlite3.OperationalError:  # uploaded before the table existed
        return set()
    finally:
        conn.close()


class Writers:
    """Threads inserting increasing ids into tenants' `t` until stopped. Records which ids
    were acknowledged (200) and what every other answer was."""

    def __init__(self, client, tenants, threads_per_tenant=3):
        self.client = client
        self.ids = itertools.count()
        self.acked = {t: set() for t in tenants}
        self.refused = {t: [] for t in tenants}
        self.stop = threading.Event()
        self.threads = [
            threading.Thread(target=self._run, args=(t,), daemon=True)
            for t in tenants
            for _ in range(threads_per_tenant)
        ]

    def _run(self, tenant):
        while not self.stop.is_set():
            i = next(self.ids)
            resp = execute(self.client, "INSERT INTO t (id) VALUES (?)", [i], tenant=tenant)
            if resp.status_code == 200:
                self.acked[tenant].add(i)
            else:
                self.refused[tenant].append((resp.status_code, code(resp)))

    def __enter__(self):
        for thread in self.threads:
            thread.start()
        return self

    def wait_for(self, n):
        deadline = time.monotonic() + 30
        while min(len(a) for a in self.acked.values()) < n:
            assert time.monotonic() < deadline, "writers made no progress"
            time.sleep(0.01)

    def __exit__(self, *exc):
        time.sleep(0.2)  # keep writing after the drain: those writes must all be refused
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=10)


def assert_nothing_lost(writers, tenant, uploaded):
    acked = writers.acked[tenant]
    assert len(acked) >= 50
    assert acked - uploaded == set(), "acknowledged writes missing from S3"
    # Nothing beyond what was acknowledged, either: no write committed after the flush.
    assert uploaded == acked
    # Writers ran across the drain, and everything after it was refused cleanly.
    assert writers.refused[tenant], "no write was attempted after the drain"
    assert set(writers.refused[tenant]) == {(409, "WRONG_OWNER")}


def test_drain_under_load_loses_no_acknowledged_write(durable, placement):
    client, _replicator, replica, setup = durable
    setup("acme")

    with Writers(client, ["acme"]) as writers:
        writers.wait_for(50)
        resp = drain(client, 1)
        assert resp.status_code == 200, resp.text

    assert placement.get("acme") is None
    assert_nothing_lost(writers, "acme", uploaded_ids(replica("acme", 1)))


def test_shutdown_under_load_loses_no_acknowledged_write(durable, placement):
    client, _replicator, replica, setup = durable
    setup("acme")
    setup("globex")

    with Writers(client, ["acme", "globex"]) as writers:
        writers.wait_for(50)
        assert main.shutdown(placement) == {"acme": True, "globex": True}

    for tenant in ("acme", "globex"):
        assert placement.get(tenant) is None
        assert_nothing_lost(writers, tenant, uploaded_ids(replica(tenant, 1)))


def test_control_a_crash_does_lose_writes(durable):
    """The same setup without a flush (Litestream killed outright) loses the writes since its
    last sync. Shows the tests above would catch a missing final sync."""
    client, replicator, replica, setup = durable
    setup("acme")

    with Writers(client, ["acme"]) as writers:
        writers.wait_for(50)
        proc = replicator._running["acme"].proc
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=5)
        writers.stop.set()

    lost = writers.acked["acme"] - uploaded_ids(replica("acme", 1))
    assert len(lost) >= 50
