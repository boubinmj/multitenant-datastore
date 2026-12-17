"""CL-06 adopt: POST /tenants/{id}/adopt, with check_only and EPOCH_MISMATCH, as the placement
controller's failover (CP-08) and rebalance (CP-07) call it (placement-controller.md).

S3 and DynamoDB are moto's. Litestream is faked: `restore` writes a small database recording
which generation it came from, and `replicate` uploads the generation's first full copy (a file
starting at TXID 1, as Litestream v0.5 does) when it starts. The last tests feed our answers to
the controller's own response parser (controller/.../move_tenant.py).
"""

import importlib.util
import json
import sqlite3
import subprocess
import threading
from pathlib import Path
from urllib.parse import urlsplit

import boto3
import pytest

from app import main
from app.replication import ReplicationConfig, Replicator, has_full_copy, replica_path

BUCKET = "tenant-bucket"
REGION = "us-east-2"
FULL_COPY = "0000/0000000000000001-0000000000000001.ltx"
MOVE_TENANT = (
    Path(__file__).resolve().parents[3] / "controller/infra/lambdas/placement/move_tenant.py"
)


# ---- fake Litestream ------------------------------------------------------------------------


class Proc:
    def __init__(self, args):
        self.args = args
        self.returncode = None
        self.signals = []

    def poll(self):
        return self.returncode

    def send_signal(self, sig):
        self.signals.append(sig)

    def wait(self, timeout=None):
        self.returncode = 0 if self.returncode is None else self.returncode
        return self.returncode

    def kill(self):
        self.returncode = -9


class FakeLitestream:
    """popen: `litestream replicate` uploads a full copy to its generation unless `upload` is
    off. run: `litestream restore` writes a db with table `restored(gen)`, unless `fail`."""

    def __init__(self, s3):
        self.s3 = s3
        self.upload = True
        self.fail = False
        self.during_restore = None  # called inside restore, while the tenant is "restoring"
        self.procs: list[Proc] = []
        self.restored: list[str] = []

    def popen(self, args):
        config = json.loads(Path(args[3]).read_text())
        replica = config["dbs"][0]["replica"]
        if self.upload:
            self.s3.put_object(Bucket=BUCKET, Key=f"{replica['path']}/{FULL_COPY}", Body=b"ltx")
        proc = Proc(args)
        self.procs.append(proc)
        return proc

    def run(self, args, **_kwargs):
        if self.during_restore is not None:
            self.during_restore()
        if self.fail:
            return subprocess.CompletedProcess(args, 1, "", "boom")
        config = json.loads(Path(args[args.index("-config") + 1]).read_text())
        source = config["dbs"][0]["replica"]["path"]
        self.restored.append(source)
        out = args[args.index("-o") + 1]
        conn = sqlite3.connect(out)
        conn.execute("CREATE TABLE restored (gen TEXT)")
        conn.execute("INSERT INTO restored VALUES (?)", [source])
        conn.commit()
        conn.close()
        return subprocess.CompletedProcess(args, 0, "", "")


@pytest.fixture
def s3(ddb):
    client = boto3.client("s3", region_name=REGION)
    client.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    return client


@pytest.fixture
def litestream(s3):
    return FakeLitestream(s3)


@pytest.fixture
def worker(client, monkeypatch, tmp_path, s3, litestream):
    data = tmp_path / "tenants"
    data.mkdir()
    monkeypatch.setattr(main, "DATA_DIR", data)
    monkeypatch.setattr(main, "WORKER_ADDR", "10.0.0.5:8080")
    monkeypatch.setattr(main, "ADOPT_FULL_COPY_TIMEOUT_SECONDS", 0.2)
    config = ReplicationConfig(bucket=BUCKET, region=REGION, config_dir=tmp_path / "ls", data_dir=data)
    replicator = Replicator(config, popen=litestream.popen, run=litestream.run, s3_client=s3)
    monkeypatch.setattr(main, "_replicator", replicator)
    return client, replicator, data


def backup(s3, generation, *, full_copy=True, tenant="acme"):
    """Pretend an earlier owner replicated this generation (with or without a full copy)."""
    name = FULL_COPY if full_copy else "0000/0000000000000005-0000000000000005.ltx"
    s3.put_object(Bucket=BUCKET, Key=f"{replica_path(tenant, generation)}/{name}", Body=b"ltx")


def orphan(placement, epoch, tenant="acme"):
    """A tenant whose last owner released (or lost) the lease at `epoch`."""
    lease = None
    for _ in range(epoch):
        if lease is not None:
            placement.release(lease)
        lease = placement.acquire(tenant, "task-old", 30, owner_addr="10.0.0.9:8080")
    placement.release(lease)


def adopt(client, from_epoch, check_only=False, tenant="acme"):
    body = {"from_epoch": from_epoch}
    if check_only:
        body["check_only"] = True
    return client.post(f"/tenants/{tenant}/adopt", json=body)


def restored_gen(data, tenant="acme"):
    conn = sqlite3.connect(data / f"{tenant}.db")
    try:
        return conn.execute("SELECT gen FROM restored").fetchone()[0]
    finally:
        conn.close()


# ---- adopt ----------------------------------------------------------------------------------


def test_adopt_restores_from_epoch_replicates_to_next_and_serves(
    worker, placement, s3, set_status, litestream
):
    client, replicator, data = worker
    orphan(placement, 3)
    backup(s3, 3)
    set_status("acme", "ACTIVE")

    resp = adopt(client, 3)

    assert resp.status_code == 200, resp.text
    assert resp.json() == {
        "tenant_id": "acme",
        "epoch": 4,
        "owner_task": "task-under-test",
        "owner_addr": "10.0.0.5:8080",
        "restored_from": 3,
    }
    lease = placement.get("acme")
    assert (lease.owner_task, lease.epoch) == ("task-under-test", 4)
    assert restored_gen(data) == replica_path("acme", 3)
    assert replicator.running_epochs() == {"acme": 4}
    assert has_full_copy(s3, BUCKET, "acme", 4)  # served only after this existed
    rows = client.post("/tenants/acme/execute", json={"sql": "SELECT gen FROM restored"})
    assert rows.status_code == 200 and rows.json()["rows"] == [["tenants/acme/gen-3"]]


def test_generation_without_a_full_copy_is_skipped(worker, placement, s3):
    """An owner that acquired e but never served it left gen-e without a full copy (rule 4):
    restore the newest earlier one that has one."""
    client, _replicator, data = worker
    orphan(placement, 3)
    backup(s3, 2)
    backup(s3, 3, full_copy=False)

    resp = adopt(client, 3)

    assert resp.status_code == 200 and resp.json()["restored_from"] == 2
    assert restored_gen(data) == replica_path("acme", 2)


def test_newer_generations_are_never_used(worker, placement, s3):
    client, _replicator, data = worker
    orphan(placement, 2)
    backup(s3, 2)
    backup(s3, 7)  # e.g. left by a stale task: not ours to restore at from_epoch 2
    assert adopt(client, 2).json()["restored_from"] == 2


def test_no_backup_at_all_starts_empty(worker, placement, set_status):
    client, _replicator, data = worker
    orphan(placement, 1)
    set_status("acme", "ACTIVE")
    resp = adopt(client, 1)
    assert resp.status_code == 200 and resp.json()["restored_from"] is None
    assert client.post("/tenants/acme/execute", json={"sql": "SELECT 1"}).status_code == 200


def test_backups_without_any_full_copy_fail_and_release(worker, placement, s3, litestream):
    client, replicator, data = worker
    orphan(placement, 2)
    backup(s3, 2, full_copy=False)

    resp = adopt(client, 2)

    assert resp.status_code == 500 and resp.json()["error"]["code"] == "ADOPT_FAILED"
    assert placement.get("acme") is None  # released (at epoch 3), never served empty
    assert replicator.running_epochs() == {}


def test_failed_restore_answers_500_not_503_and_releases(worker, placement, s3, litestream):
    """503 would tell the controller "still restoring, holds the lease" and make it wait."""
    client, replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    litestream.fail = True

    resp = adopt(client, 1)

    assert resp.status_code == 500 and resp.json()["error"]["code"] == "ADOPT_FAILED"
    assert placement.get("acme") is None
    assert main._held_lease("acme") is None


def test_no_full_copy_in_the_new_generation_fails_and_releases(worker, placement, s3, litestream):
    client, replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    litestream.upload = False  # replication never gets its first copy to S3

    resp = adopt(client, 1)

    assert resp.status_code == 500 and "no full copy in gen-2" in resp.json()["error"]["message"]
    assert placement.get("acme") is None
    assert replicator.running_epochs() == {}


def test_epoch_mismatch_takes_nothing_and_reports_the_current_epoch(worker, placement, s3, litestream):
    client, _replicator, _data = worker
    orphan(placement, 5)

    resp = adopt(client, 4)

    assert resp.status_code == 409
    body = resp.json()
    assert body["error"]["code"] == "EPOCH_MISMATCH" and body["epoch"] == 5
    assert "request_id" in body["error"]
    assert placement.get("acme") is None  # still free, still at 5
    assert litestream.restored == []


def test_unknown_tenant_is_epoch_mismatch_at_zero(worker):
    client, _replicator, _data = worker
    resp = adopt(client, 1, tenant="ghost")
    assert resp.status_code == 409 and resp.json()["epoch"] == 0


def test_live_lease_elsewhere_is_wrong_owner(worker, placement, litestream):
    client, _replicator, _data = worker
    placement.acquire("acme", "task-other", 30)
    resp = adopt(client, 1)
    assert resp.status_code == 409 and resp.json()["error"]["code"] == "WRONG_OWNER"
    assert litestream.restored == []


def test_adopt_is_idempotent(worker, placement, s3, litestream):
    client, _replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    first = adopt(client, 1).json()

    again = adopt(client, 1)  # e.g. the controller retried after a timeout

    assert again.status_code == 200 and again.json()["epoch"] == first["epoch"] == 2
    assert len(litestream.restored) == 1  # no second restore
    assert placement.get("acme").epoch == 2


def test_while_restoring(worker, placement, s3, litestream, set_status):
    """During the restore: a repeat adopt and a check-only adopt answer 503 (holding the lease,
    not serving yet), statements get WRONG_OWNER, a drain is refused."""
    client, _replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    set_status("acme", "ACTIVE")
    seen = {}

    def probe():
        seen["adopt"] = adopt(client, 1)
        seen["check"] = adopt(client, 1, check_only=True)
        seen["execute"] = client.post("/tenants/acme/execute", json={"sql": "SELECT 1"})
        seen["drain"] = client.post("/tenants/acme/drain", json={"epoch": 2})

    litestream.during_restore = probe
    assert adopt(client, 1).status_code == 200

    assert seen["adopt"].status_code == 503
    assert seen["check"].status_code == 503
    assert seen["execute"].status_code == 409
    assert seen["execute"].json()["error"]["code"] == "WRONG_OWNER"
    assert seen["drain"].status_code == 409
    assert seen["drain"].json()["error"]["code"] == "TENANT_RESTORING"


def test_heartbeat_renews_but_does_not_replicate_a_restoring_tenant(worker, placement, s3, litestream, clock):
    client, replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    during = {}

    def heartbeat_mid_restore():
        clock.advance(25_000)  # a slow restore: most of the lease used up
        main.renew_all(placement)
        during["running"] = replicator.running_epochs()
        during["lease_until"] = placement.get("acme").lease_until_ms

    litestream.during_restore = heartbeat_mid_restore
    assert adopt(client, 1).status_code == 200
    assert during["running"] == {}  # the half-restored tenant wasn't replicated
    assert during["lease_until"] > clock.now_ms + 20_000  # but its lease was renewed


def test_rollback_drain_then_adopt_back(worker, placement, s3, set_status):
    """A move rolled back: this task drained at e, the target never adopted, so the controller
    adopts it back here at e. It re-acquires at e+1 from what the drain flushed to gen-e."""
    client, replicator, data = worker
    orphan(placement, 1)
    backup(s3, 1)
    set_status("acme", "ACTIVE")
    assert adopt(client, 1).json()["epoch"] == 2

    assert client.post("/tenants/acme/drain", json={"epoch": 2}).status_code == 200
    back = adopt(client, 2)

    assert back.status_code == 200 and back.json() == {**back.json(), "epoch": 3, "restored_from": 2}
    assert replicator.running_epochs() == {"acme": 3}


# ---- check_only -----------------------------------------------------------------------------


def test_check_only_reports_a_served_lease(worker, placement, s3):
    client, _replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    adopt(client, 1)
    resp = adopt(client, 1, check_only=True)
    assert resp.status_code == 200 and resp.json()["epoch"] == 2


def test_check_only_never_acquires(worker, placement, s3, litestream):
    client, _replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)

    resp = adopt(client, 1, check_only=True)

    assert resp.status_code == 409 and resp.json()["error"]["code"] == "WRONG_OWNER"
    assert placement.get("acme") is None and litestream.restored == []


def test_check_only_after_losing_the_lease(worker, placement, s3, clock):
    client, _replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    adopt(client, 1)
    clock.advance(main.LEASE_SECONDS * 1000 + 1)
    placement.acquire("acme", "task-other", 30)
    assert adopt(client, 1, check_only=True).status_code == 409


def test_invalid_request(worker):
    client, _replicator, _data = worker
    resp = client.post("/tenants/acme/adopt", json={})
    assert resp.status_code == 400 and resp.json()["error"]["code"] == "INVALID_REQUEST"
    assert client.post("/tenants/a.b/adopt", json={"from_epoch": 1}).status_code == 400


def test_without_replication_adopt_starts_empty(client, placement):
    """Local docker compose: no bucket, nothing to restore from or replicate to."""
    orphan(placement, 1)
    resp = adopt(client, 1)
    assert resp.status_code == 200 and resp.json()["restored_from"] is None


# ---- full-copy detection (Litestream v0.5 layout) --------------------------------------------


@pytest.mark.parametrize(
    "key, full",
    [
        ("0000/0000000000000001-0000000000000001.ltx", True),  # first upload
        ("0009/0000000000000001-00000000000003e8.ltx", True),  # a snapshot
        ("0002/0000000000000001-0000000000000040.ltx", True),  # compacted from TXID 1
        ("0000/0000000000000002-0000000000000002.ltx", False),  # a later change only
        ("0009/0000000000000011-0000000000000040.ltx", False),
        ("ltx/0/0000000000000001-0000000000000001.ltx", False),  # not Litestream's S3 layout
    ],
)
def test_full_copy_detection(s3, key, full):
    s3.put_object(Bucket=BUCKET, Key=f"{replica_path('acme', 1)}/{key}", Body=b"x")
    assert has_full_copy(s3, BUCKET, "acme", 1) is full


# ---- the controller's own parser reads our answers --------------------------------------------


@pytest.fixture
def controller(worker, monkeypatch):
    """move_tenant._adopt, with its HTTP call routed to this worker's TestClient."""
    spec = importlib.util.spec_from_file_location("move_tenant_under_test", MOVE_TENANT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    client = worker[0]

    def post_json(url, body, timeout):
        resp = client.post(urlsplit(url).path, json=body)
        return resp.status_code, resp.json()

    monkeypatch.setattr(module, "post_json", post_json)
    return module


def test_controller_reads_a_successful_adopt(controller, placement, s3):
    orphan(placement, 3)
    backup(s3, 3)
    assert controller._adopt("10.0.0.5:8080", "acme", 3, 120) == ("ok", 4)
    assert controller._adopt("10.0.0.5:8080", "acme", 3, 120, check_only=True) == ("ok", 4)


def test_controller_reads_epoch_mismatch(controller, placement):
    orphan(placement, 5)
    assert controller._adopt("10.0.0.5:8080", "acme", 4, 120) == ("epoch_mismatch", 5)


def test_controller_reads_wrong_owner(controller, placement):
    placement.acquire("acme", "task-other", 30)
    assert controller._adopt("10.0.0.5:8080", "acme", 1, 120) == ("wrong_owner", None)
    assert controller._adopt("10.0.0.5:8080", "acme", 1, 120, check_only=True) == ("wrong_owner", None)


def test_controller_reads_a_failed_restore_as_failed_not_restoring(controller, placement, s3, litestream):
    orphan(placement, 1)
    backup(s3, 1)
    litestream.fail = True
    result, _detail = controller._adopt("10.0.0.5:8080", "acme", 1, 120)
    assert result == "failed"


def test_controller_reads_restoring(controller, placement, s3, litestream):
    orphan(placement, 1)
    backup(s3, 1)
    seen = {}
    litestream.during_restore = lambda: seen.update(
        check=controller._adopt("10.0.0.5:8080", "acme", 1, 120, check_only=True)
    )
    controller._adopt("10.0.0.5:8080", "acme", 1, 120)
    assert seen["check"][0] == "restoring"


def test_concurrent_adopts_only_one_restores(worker, placement, s3, litestream):
    client, _replicator, _data = worker
    orphan(placement, 1)
    backup(s3, 1)
    gate = threading.Event()
    litestream.during_restore = lambda: gate.wait(2)
    results = []
    threads = [threading.Thread(target=lambda: results.append(adopt(client, 1).status_code))
               for _ in range(2)]
    for t in threads:
        t.start()
    threading.Timer(0.3, gate.set).start()
    for t in threads:
        t.join(timeout=10)
    assert sorted(results) == [200, 503]
    assert len(litestream.restored) == 1
