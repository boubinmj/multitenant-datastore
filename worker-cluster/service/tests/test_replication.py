"""Replicator tests with a fake process launcher and a fake `litestream restore`: no Litestream
binary needed. S3 is moto's (the `ddb` fixture in conftest.py starts mock_aws)."""

import datetime
import json
import random
import signal
import sqlite3
import subprocess

import boto3
import pytest

from app import main, pitr, verify_backups
from app.placement import Lease
from app.replication import ReplicationConfig, Replicator, RestoreFailed, replica_path

BUCKET = "tenant-bucket"
REGION = "us-east-2"


class FakeProc:
    def __init__(self, args):
        self.args = args
        self.returncode = None
        self.signals = []
        self.killed = False

    def poll(self):
        return self.returncode

    def send_signal(self, sig):
        self.signals.append(sig)

    def kill(self):
        self.killed = True
        self.returncode = -9

    def wait(self, timeout=None):
        self.returncode = 0 if self.returncode is None else self.returncode
        return self.returncode

    def crash(self):
        self.returncode = 1


class FakeLauncher:
    def __init__(self):
        self.procs: list[FakeProc] = []

    def __call__(self, args):
        proc = FakeProc(args)
        self.procs.append(proc)
        return proc


class FakeRestore:
    """Stands in for subprocess.run(["litestream", "restore", ...]).

    Writes a real SQLite file with table t holding `rows` to the -o path, or fails."""

    def __init__(self):
        self.calls: list[list[str]] = []
        self.configs: list[dict] = []
        self.rows = [(7,)]
        self.returncode = 0
        self.output = "db"  # "db", "none" (writes nothing) or "garbage"

    def __call__(self, args, **_kwargs):
        self.calls.append(args)
        with open(args[args.index("-config") + 1]) as f:
            self.configs.append(json.load(f))
        if self.returncode != 0:
            return subprocess.CompletedProcess(args, self.returncode, "", "access denied")
        out = args[args.index("-o") + 1]
        if self.output == "db":
            conn = sqlite3.connect(out)
            conn.execute("CREATE TABLE t (x INTEGER)")
            conn.executemany("INSERT INTO t VALUES (?)", self.rows)
            conn.commit()
            conn.close()
        elif self.output == "garbage":
            with open(out, "wb") as f:
                f.write(b"not a database" * 100)
        return subprocess.CompletedProcess(args, 0, "", "")


@pytest.fixture
def s3(ddb):
    client = boto3.client("s3", region_name=REGION)
    client.create_bucket(
        Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION}
    )
    return client


def backup(s3, tenant_id: str, generation: int) -> None:
    """Pretend an earlier owner replicated this generation."""
    s3.put_object(
        Bucket=BUCKET, Key=f"{replica_path(tenant_id, generation)}/ltx/0/0001.ltx", Body=b"x"
    )


@pytest.fixture
def restorer():
    return FakeRestore()


def lease(tenant_id="acme", epoch=1):
    return Lease(tenant_id, "task-a", epoch, 10**12)


@pytest.fixture
def launcher():
    return FakeLauncher()


@pytest.fixture
def config(tmp_path):
    data = tmp_path / "tenants"
    data.mkdir()
    return ReplicationConfig(
        bucket=BUCKET,
        region=REGION,
        config_dir=tmp_path / "litestream",
        data_dir=data,
    )


@pytest.fixture
def make_replicator(config, launcher):
    def make(kms_key_for=lambda _t: None, default_key=None):
        cfg = config
        if default_key:
            cfg = ReplicationConfig(**{**config.__dict__, "default_kms_key_id": default_key})
        return Replicator(cfg, kms_key_for=kms_key_for, popen=launcher)

    return make


@pytest.fixture
def restoring_replicator(config, launcher, restorer, s3):
    return Replicator(config, popen=launcher, run=restorer, s3_client=s3)


def touch_db(config, tenant_id="acme"):
    (config.data_dir / f"{tenant_id}.db").touch()


def written_config(proc) -> dict:
    # args: [binary, "replicate", "-config", path]
    with open(proc.args[3]) as f:
        return json.load(f)


def test_replica_path_is_generation_prefix():
    assert replica_path("acme", 3) == "tenants/acme/gen-3"


def test_start_writes_per_tenant_config_and_launches(make_replicator, config, launcher):
    touch_db(config)
    make_replicator().start(lease(epoch=3))

    [proc] = launcher.procs
    assert proc.args[:3] == ["litestream", "replicate", "-config"]
    cfg = written_config(proc)
    [db] = cfg["dbs"]
    assert db["path"] == str(config.data_dir / "acme.db")
    assert db["replica"] == {
        "type": "s3",
        "bucket": "tenant-bucket",
        "path": "tenants/acme/gen-3",
        "sync-interval": "1s",
        "region": "us-east-2",
    }


def test_tenant_kms_key_wins_over_default(make_replicator, config, launcher):
    touch_db(config)
    r = make_replicator(kms_key_for=lambda t: f"arn:key/{t}", default_key="arn:key/default")
    r.start(lease())
    assert written_config(launcher.procs[0])["dbs"][0]["replica"]["sse-kms-key-id"] == "arn:key/acme"


def test_default_kms_key_when_tenant_has_none(make_replicator, config, launcher):
    touch_db(config)
    make_replicator(default_key="arn:key/default").start(lease())
    assert written_config(launcher.procs[0])["dbs"][0]["replica"]["sse-kms-key-id"] == "arn:key/default"


def test_no_kms_key_leaves_bucket_default(make_replicator, config, launcher):
    touch_db(config)
    make_replicator().start(lease())
    assert "sse-kms-key-id" not in written_config(launcher.procs[0])["dbs"][0]["replica"]


def test_start_is_idempotent_for_same_epoch(make_replicator, config, launcher):
    touch_db(config)
    r = make_replicator()
    r.start(lease(epoch=1))
    r.start(lease(epoch=1))
    assert len(launcher.procs) == 1


def test_new_epoch_restarts_to_new_generation(make_replicator, config, launcher):
    touch_db(config)
    r = make_replicator()
    r.start(lease(epoch=1))
    r.start(lease(epoch=2))

    old, new = launcher.procs
    assert old.signals == [signal.SIGTERM]
    assert written_config(new)["dbs"][0]["replica"]["path"] == "tenants/acme/gen-2"
    assert r.running_epochs() == {"acme": 2}


def test_missing_db_file_is_not_replicated(make_replicator, launcher):
    make_replicator().start(lease())
    assert launcher.procs == []


def test_stop_signals_immediately_and_removes_config(make_replicator, config, launcher):
    touch_db(config)
    r = make_replicator()
    r.start(lease())
    config_file = launcher.procs[0].args[3]

    r.stop("acme")
    assert launcher.procs[0].signals == [signal.SIGTERM]
    assert r.running_epochs() == {}
    assert not (config.config_dir / "acme.yml").exists()
    assert config_file.endswith("acme.yml")


def test_reconcile_adds_removes_and_restarts(make_replicator, config, launcher):
    for t in ("a", "b", "c"):
        touch_db(config, t)
    r = make_replicator()
    r.reconcile({"a": lease("a"), "b": lease("b")})
    assert set(r.running_epochs()) == {"a", "b"}

    launcher.procs[0].crash()  # "a" died
    r.reconcile({"a": lease("a"), "c": lease("c")})  # "b" no longer held, "c" new

    assert set(r.running_epochs()) == {"a", "c"}
    b_proc = launcher.procs[1]
    assert b_proc.signals == [signal.SIGTERM]
    assert len(launcher.procs) == 4  # a, b, then restarted a, new c


def test_reconcile_survives_one_failing_tenant(make_replicator, config, launcher):
    touch_db(config, "a")
    touch_db(config, "b")

    def flaky(tenant_id):
        if tenant_id == "a":
            raise ConnectionError("dynamodb down")
        return None

    r = make_replicator(kms_key_for=flaky)
    r.reconcile({"a": lease("a"), "b": lease("b")})
    assert set(r.running_epochs()) == {"b"}


def test_stop_all_waits_for_final_sync(make_replicator, config, launcher):
    touch_db(config, "a")
    touch_db(config, "b")
    r = make_replicator()
    r.start(lease("a"))
    r.start(lease("b"))

    r.stop_all()
    assert all(p.signals == [signal.SIGTERM] for p in launcher.procs)
    assert all(p.returncode == 0 for p in launcher.procs)  # waited, not killed
    assert r.running_epochs() == {}


# ---- restore ------------------------------------------------------------------------


def test_no_backup_means_nothing_to_restore(restoring_replicator, restorer, config):
    assert restoring_replicator.restore("acme", 1, config.data_dir / "acme.db") is None
    assert restorer.calls == []
    assert not (config.data_dir / "acme.db").exists()


def test_latest_generation_is_newest_below_epoch(restoring_replicator, s3):
    for gen in (1, 2, 5):
        backup(s3, "acme", gen)
    backup(s3, "acme-two", 4)  # another tenant whose ID starts the same way
    assert restoring_replicator.latest_generation("acme", 5) == 2
    assert restoring_replicator.latest_generation("acme", 6) == 5
    assert restoring_replicator.latest_generation("acme", 1) is None


def test_restore_runs_litestream_on_newest_generation(restoring_replicator, restorer, config, s3):
    backup(s3, "acme", 1)
    backup(s3, "acme", 2)
    dest = config.data_dir / "acme.db"

    assert restoring_replicator.restore("acme", 3, dest) == 2

    [args] = restorer.calls
    assert args[:3] == ["litestream", "restore", "-config"]
    assert args[-1] == str(dest)
    assert restorer.configs[0]["dbs"][0]["replica"]["path"] == "tenants/acme/gen-2"
    conn = sqlite3.connect(dest)
    assert conn.execute("SELECT x FROM t").fetchall() == [(7,)]
    assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    conn.close()
    # No temp files or restore config left behind.
    assert sorted(p.name for p in config.data_dir.iterdir()) == ["acme.db"]
    assert list(config.config_dir.iterdir()) == []


@pytest.mark.parametrize("failure", ["exit", "no-output", "garbage"])
def test_failed_restore_raises_and_writes_nothing(
    restoring_replicator, restorer, config, s3, failure
):
    backup(s3, "acme", 1)
    if failure == "exit":
        restorer.returncode = 1
    else:
        restorer.output = "none" if failure == "no-output" else "garbage"
    dest = config.data_dir / "acme.db"

    with pytest.raises(RestoreFailed):
        restoring_replicator.restore("acme", 2, dest)
    assert list(config.data_dir.iterdir()) == []


def test_config_from_env(monkeypatch, tmp_path):
    monkeypatch.delenv("TENANT_BUCKET_NAME", raising=False)
    assert ReplicationConfig.from_env(tmp_path) is None

    monkeypatch.setenv("TENANT_BUCKET_NAME", "b")
    monkeypatch.setenv("TENANT_BUCKET_REGION", "us-east-2")
    monkeypatch.setenv("LITESTREAM_DEFAULT_KMS_KEY_ID", "arn:key/default")
    cfg = ReplicationConfig.from_env(tmp_path)
    assert (cfg.bucket, cfg.region, cfg.default_kms_key_id) == ("b", "us-east-2", "arn:key/default")
    assert cfg.data_dir == tmp_path


# ---- wiring into the API ------------------------------------------------------------


@pytest.fixture
def replicated_client(client, monkeypatch, tmp_path, launcher, restorer, s3):
    data = tmp_path / "tenants"
    data.mkdir()
    monkeypatch.setattr(main, "DATA_DIR", data)
    config = ReplicationConfig(
        bucket=BUCKET,
        region=REGION,
        config_dir=tmp_path / "litestream",
        data_dir=data,
    )
    replicator = Replicator(config, popen=launcher, run=restorer, s3_client=s3)
    monkeypatch.setattr(main, "_replicator", replicator)
    return client, replicator


def test_create_tenant_starts_replication(replicated_client):
    client, replicator = replicated_client
    resp = client.post("/tenants/acme")
    assert resp.status_code == 201
    assert resp.json()["restored_from"] is None  # new tenant: empty database
    assert replicator.running_epochs() == {"acme": 1}


def test_takeover_restores_then_replicates_to_new_generation(
    replicated_client, placement, clock, s3, restorer, set_status
):
    client, replicator = replicated_client
    # Another task owned acme at epoch 1, backed it up, then died (lease expired).
    placement.acquire("acme", "task-dead", main.LEASE_SECONDS)
    backup(s3, "acme", 1)
    clock.advance(main.LEASE_SECONDS * 1000 + 1)

    resp = client.post("/tenants/acme")
    assert resp.status_code == 201
    assert (resp.json()["epoch"], resp.json()["restored_from"]) == (2, 1)
    assert replicator.running_epochs() == {"acme": 2}

    set_status("acme", "ACTIVE")
    rows = client.post("/tenants/acme/execute", json={"sql": "SELECT x FROM t"})
    assert rows.json()["rows"] == [[7]]  # served from the restored data


def test_failed_restore_releases_lease_and_serves_nothing(
    replicated_client, placement, clock, s3, restorer
):
    client, replicator = replicated_client
    # An earlier owner backed acme up at epoch 1 and died, so this task gets epoch 2.
    placement.acquire("acme", "task-dead", main.LEASE_SECONDS)
    backup(s3, "acme", 1)
    clock.advance(main.LEASE_SECONDS * 1000 + 1)
    restorer.returncode = 1

    resp = client.post("/tenants/acme")
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "RESTORE_FAILED"
    assert placement.get("acme") is None  # released: another attempt can take it
    assert "acme" not in main._leases
    assert not (main.DATA_DIR / "acme.db").exists()  # never an empty stand-in
    assert replicator.running_epochs() == {}


def test_stale_local_file_is_replaced_from_s3(replicated_client, placement, clock, s3):
    client, _ = replicated_client
    # This task held acme at epoch 1, lost it, and a later owner wrote gen-2.
    stale = sqlite3.connect(main.DATA_DIR / "acme.db")
    stale.execute("CREATE TABLE stale (x)")
    stale.commit()
    stale.close()
    placement.acquire("acme", "task-other", main.LEASE_SECONDS)  # epoch 1
    clock.advance(main.LEASE_SECONDS * 1000 + 1)
    placement.acquire("acme", "task-other", main.LEASE_SECONDS)  # epoch 2
    backup(s3, "acme", 2)
    clock.advance(main.LEASE_SECONDS * 1000 + 1)

    resp = client.post("/tenants/acme")
    assert resp.status_code == 201
    assert resp.json()["restored_from"] == 2
    conn = sqlite3.connect(main.DATA_DIR / "acme.db")
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
    conn.close()
    assert tables == {"t"}


def test_owned_tenant_with_file_is_still_tenant_exists(replicated_client, restorer):
    client, _ = replicated_client
    client.post("/tenants/acme")
    resp = client.post("/tenants/acme")
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "TENANT_EXISTS"
    assert restorer.calls == []


def test_owned_tenant_missing_file_restarts_at_new_epoch(replicated_client, s3, restorer):
    client, replicator = replicated_client
    client.post("/tenants/acme")  # epoch 1, empty
    backup(s3, "acme", 1)  # it replicated
    (main.DATA_DIR / "acme.db").unlink()

    resp = client.post("/tenants/acme")
    assert resp.status_code == 201
    assert (resp.json()["epoch"], resp.json()["restored_from"]) == (2, 1)
    assert replicator.running_epochs() == {"acme": 2}


# ---- point-in-time restore (CL-13, app.pitr) ---------------------------------------------

T0 = datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc)


def test_pick_generation_newest_started_by_then():
    starts = {1: T0, 2: T0 + datetime.timedelta(hours=1), 3: T0 + datetime.timedelta(hours=2)}
    assert pitr.pick_generation(starts, None) == 3
    assert pitr.pick_generation(starts, T0 + datetime.timedelta(minutes=90)) == 2
    with pytest.raises(RestoreFailed):
        pitr.pick_generation(starts, T0 - datetime.timedelta(seconds=1))


def test_parse_time_needs_a_timezone():
    assert pitr.parse_time("2026-12-14T15:04:05Z").tzinfo is not None
    with pytest.raises(ValueError):
        pitr.parse_time("2026-12-14T15:04:05")


def test_pitr_restores_to_a_file_as_of_a_time(s3, restorer, tmp_path):
    backup(s3, "acme", 1)
    backup(s3, "acme", 2)
    at = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)
    out = tmp_path / "out.db"

    assert pitr.run_pitr("acme", out, bucket=BUCKET, region=REGION, at=at, s3=s3, run=restorer) == 2

    [args] = restorer.calls
    assert args[args.index("-timestamp") + 1] == at.strftime("%Y-%m-%dT%H:%M:%SZ")
    assert restorer.configs[0]["dbs"][0]["replica"]["path"] == "tenants/acme/gen-2"
    assert sqlite3.connect(out).execute("SELECT x FROM t").fetchall() == [(7,)]


def test_pitr_latest_has_no_timestamp(s3, restorer, tmp_path):
    backup(s3, "acme", 1)
    pitr.run_pitr("acme", tmp_path / "out.db", bucket=BUCKET, region=REGION, s3=s3, run=restorer)
    assert "-timestamp" not in restorer.calls[0]


def test_pitr_never_overwrites(s3, restorer, tmp_path):
    backup(s3, "acme", 1)
    out = tmp_path / "out.db"
    out.write_text("keep me")
    with pytest.raises(RestoreFailed):
        pitr.run_pitr("acme", out, bucket=BUCKET, region=REGION, s3=s3, run=restorer)
    assert out.read_text() == "keep me"
    assert restorer.calls == []


def test_pitr_without_backups_fails(s3, restorer, tmp_path):
    with pytest.raises(RestoreFailed):
        pitr.run_pitr("nobody", tmp_path / "o.db", bucket=BUCKET, region=REGION, s3=s3, run=restorer)


# ---- nightly verification (CL-13, app.verify_backups) ------------------------------------


def test_pick_sample_includes_always_and_caps_size():
    tenants = ["a", "b", "c", "d", "canary"]
    sample = verify_backups.pick_sample(tenants, 2, ["canary", "gone"], random.Random(1))
    assert sample[0] == "canary"
    assert len(sample) == 3 and len(set(sample)) == 3


def test_verify_restores_and_checks_each_sampled_tenant(s3, restorer):
    backup(s3, "a", 1)
    backup(s3, "b", 3)
    lines: list[str] = []

    results = verify_backups.verify(
        bucket=BUCKET, region=REGION, sample_size=5, always=[], s3=s3, run=restorer, out=lines.append
    )

    assert {r["tenant_id"]: r["generation"] for r in results} == {"a": 1, "b": 3}
    assert all(r["VerifyFailed"] == 0 and r["integrity_check"] == "ok" for r in results)
    assert all(r["DatabaseBytes"] > 0 and r["RestoreSeconds"] >= 0 for r in results)
    record = json.loads(lines[0])
    metrics = record["_aws"]["CloudWatchMetrics"][0]
    assert metrics["Namespace"] == "mtdb/backups"
    assert {m["Name"] for m in metrics["Metrics"]} >= {"RestoreSeconds", "VerifyFailed"}
    assert json.loads(lines[-1])["failed"] == []


def test_verify_reports_a_bad_restore(s3, restorer):
    backup(s3, "a", 1)
    restorer.output = "garbage"
    lines: list[str] = []

    [result] = verify_backups.verify(
        bucket=BUCKET, region=REGION, sample_size=5, always=[], s3=s3, run=restorer, out=lines.append
    )

    assert result["VerifyFailed"] == 1 and "error" in result
    assert json.loads(lines[-1])["failed"] == ["a"]


def test_lost_lease_stops_replication(replicated_client, placement, clock):
    client, replicator = replicated_client
    client.post("/tenants/acme")
    clock.advance(main.LEASE_SECONDS * 1000 + 1)
    placement.acquire("acme", "task-other", main.LEASE_SECONDS)

    main.renew_all(placement)
    assert replicator.running_epochs() == {}


def test_request_that_finds_lease_gone_stops_replication(replicated_client, clock):
    client, replicator = replicated_client
    client.post("/tenants/acme")
    clock.advance(main.LEASE_SECONDS * 1000 + 1)

    assert client.post("/tenants/acme/execute", json={"sql": "SELECT 1"}).status_code == 409
    assert replicator.running_epochs() == {}
