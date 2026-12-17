"""DELETE /tenants/{id} (CP-06): drop a DELETING tenant's lease, replication and files, and the
refusals that keep it dropped (POST /tenants/{id} and adopt refuse DELETING / DELETED).

The last tests run the control plane's own release_tenant Lambda against this endpoint.
"""

import importlib.util
import json
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from app import main
from app.replication import ReplicationConfig, Replicator

RELEASE_TENANT = (
    Path(__file__).resolve().parents[3] / "controller/infra/lambdas/delete/release_tenant.py"
)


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


class Launcher:
    def __init__(self):
        self.procs: list[Proc] = []

    def __call__(self, args):
        proc = Proc(args)
        self.procs.append(proc)
        return proc


@pytest.fixture
def launcher():
    return Launcher()


@pytest.fixture
def worker(client, monkeypatch, tmp_path, launcher):
    """The worker with replication on (a fake Litestream launcher, no S3 restore needed)."""
    data = tmp_path / "tenants"
    data.mkdir()
    monkeypatch.setattr(main, "DATA_DIR", data)
    config = ReplicationConfig(bucket="b", region="us-east-2", config_dir=tmp_path / "ls", data_dir=data)
    replicator = Replicator(config, popen=launcher)
    monkeypatch.setattr(replicator, "restore", lambda *_a: None)  # new tenants: nothing to restore
    monkeypatch.setattr(main, "_replicator", replicator)
    return client, replicator, data


@pytest.fixture
def acme(worker, provision, set_status):
    """A provisioned tenant this task owns and replicates, then marked DELETING by CP-04."""
    client, _replicator, data = worker
    assert provision("acme").status_code == 201
    assert client.post("/tenants/acme/execute", json={"sql": "CREATE TABLE t (x)"}).status_code == 200
    (data / ".acme.db-litestream").mkdir()  # Litestream's local working directory
    set_status("acme", "DELETING")
    return "acme"


def delete(client, tenant="acme"):
    return client.delete(f"/tenants/{tenant}")


def code(resp):
    return resp.json()["error"]["code"]


def files(data, tenant="acme"):
    names = [f"{tenant}.db", f"{tenant}.db-wal", f"{tenant}.db-shm", f".{tenant}.db-litestream"]
    return [n for n in names if (data / n).exists()]


# ---- DELETE /tenants/{id} -------------------------------------------------------------------


def test_owner_releases_stops_replication_and_removes_files(worker, acme, placement, launcher):
    client, replicator, data = worker
    assert replicator.running_epochs() == {"acme": 1}

    resp = delete(client)

    assert resp.status_code == 200
    assert resp.json() == {"tenant_id": "acme", "released": True, "removed": True}
    assert placement.get("acme") is None  # released...
    assert placement.acquire("acme", "task-x", 30).epoch == 2  # ...keeping the epoch
    assert main._held_lease("acme") is None  # no longer renewed
    assert replicator.running_epochs() == {}
    assert launcher.procs[0].signals  # Litestream told to stop
    assert launcher.procs[0].returncode is None  # but not waited for: no final sync
    assert files(data) == []


def test_repeat_is_200_with_nothing_to_do(worker, acme):
    client, _replicator, _data = worker
    delete(client)
    resp = delete(client)
    assert resp.status_code == 200
    assert resp.json() == {"tenant_id": "acme", "released": False, "removed": False}


def test_deleted_status_is_accepted_too(worker, acme, set_status):
    client, _replicator, _data = worker
    set_status("acme", "DELETED")
    assert delete(client).json()["released"] is True


def test_a_task_that_never_had_the_tenant_answers_200(worker, set_status):
    client, _replicator, _data = worker
    set_status("ghost", "DELETING")
    resp = delete(client, "ghost")
    assert resp.status_code == 200 and resp.json() == {
        "tenant_id": "ghost", "released": False, "removed": False,
    }


def test_stale_file_without_a_lease_is_removed(worker, set_status):
    """A task left with a file from an earlier attempt (no lease) cleans it up."""
    client, _replicator, data = worker
    (data / "acme.db").write_bytes(b"old")
    set_status("acme", "DELETING")
    assert delete(client).json() == {"tenant_id": "acme", "released": False, "removed": True}
    assert files(data) == []


def test_lease_taken_over_elsewhere_is_fine(worker, acme, placement, clock):
    """Our local lease is stale (another task took over): release raises LeaseLost, which is
    fine; their lease is left alone."""
    client, _replicator, data = worker
    clock.advance(main.LEASE_SECONDS * 1000 + 1)
    placement.acquire("acme", "task-other", 30)

    resp = delete(client)

    assert resp.status_code == 200 and resp.json()["released"] is False
    assert resp.json()["removed"] is True
    assert placement.get("acme").owner_task == "task-other"


@pytest.mark.parametrize("status", ["ACTIVE", "SUSPENDED", "PROVISIONING"])
def test_a_live_tenant_is_never_wiped(worker, acme, set_status, placement, status):
    client, replicator, data = worker
    set_status("acme", status)

    resp = delete(client)

    assert resp.status_code == 409 and code(resp) == "TENANT_NOT_DELETING"
    assert placement.get("acme").owner_task == "task-under-test"
    assert replicator.running_epochs() == {"acme": 1}
    assert "acme.db" in files(data)


def test_no_tenants_row_is_not_deleting(worker):
    client, _replicator, _data = worker
    resp = delete(client, "ghost")
    assert resp.status_code == 409 and code(resp) == "TENANT_NOT_DELETING"


def test_tenants_table_unreachable_is_503_and_changes_nothing(worker, acme, catalog, monkeypatch):
    client, replicator, _data = worker

    def unreachable(_tenant):
        raise RuntimeError("dynamodb unreachable")

    monkeypatch.setattr(catalog, "get_status", unreachable)
    resp = delete(client)
    assert resp.status_code == 503 and code(resp) == "TENANTS_UNAVAILABLE"
    assert replicator.running_epochs() == {"acme": 1}


def test_failed_release_is_503_but_still_stops_and_cleans_up(worker, acme, placement, monkeypatch):
    client, replicator, data = worker

    def unreachable(_lease):
        raise RuntimeError("dynamodb unreachable")

    monkeypatch.setattr(placement, "release", unreachable)
    resp = delete(client)

    assert resp.status_code == 503 and code(resp) == "PLACEMENT_UNAVAILABLE"
    # Safe for the next step (deleting backups) either way: nothing replicates any more, the
    # lease isn't renewed and lapses on its own.
    assert replicator.running_epochs() == {} and files(data) == []
    assert main._held_lease("acme") is None
    # The workflow's retry then succeeds.
    assert delete(client).status_code == 200


def test_waits_for_a_running_statement(worker, acme):
    client, _replicator, data = worker
    order = []
    lock = main._lock_for("acme")
    lock.acquire()  # a statement (or migration, or drain) is running
    result = {}
    deleter = threading.Thread(target=lambda: result.update(resp=delete(client)))
    deleter.start()
    time.sleep(0.3)
    order.append(("statement done", files(data) != []))
    lock.release()
    deleter.join(timeout=5)
    assert result["resp"].status_code == 200
    assert order == [("statement done", True)]  # files still there while it ran
    assert files(data) == []


def test_refused_while_an_adopt_restores_it(worker, set_status):
    client, _replicator, _data = worker
    set_status("acme", "DELETING")
    main._restoring.add("acme")
    resp = delete(client)
    assert resp.status_code == 503 and code(resp) == "TENANT_RESTORING"


def test_heartbeat_does_not_bring_it_back(worker, acme, placement):
    client, replicator, _data = worker
    delete(client)
    main.renew_all(placement)
    assert replicator.running_epochs() == {}
    assert placement.get("acme") is None


def test_statements_after_the_delete_are_refused(worker, acme):
    client, _replicator, _data = worker
    delete(client)
    resp = client.post("/tenants/acme/execute", json={"sql": "SELECT 1"})
    assert resp.status_code == 409 and code(resp) == "WRONG_OWNER"


# ---- nothing takes a deleted tenant back on --------------------------------------------------


@pytest.mark.parametrize("status", ["DELETING", "DELETED"])
def test_assign_refuses_a_tenant_being_deleted(worker, set_status, placement, status):
    client, _replicator, data = worker
    set_status("acme", status)
    resp = client.post("/tenants/acme")
    assert resp.status_code == 403 and code(resp) == "TENANT_NOT_ACTIVE"
    assert placement.get("acme") is None and files(data) == []


def test_assign_still_works_without_a_tenants_row(worker):
    """Local docker compose assigns before writing the row."""
    client, _replicator, _data = worker
    assert client.post("/tenants/acme").status_code == 201


@pytest.mark.parametrize("status", ["DELETING", "DELETED"])
def test_adopt_refuses_a_tenant_being_deleted(worker, set_status, placement, status):
    client, _replicator, _data = worker
    placement.release(placement.acquire("acme", "task-old", 30))
    set_status("acme", status)
    resp = client.post("/tenants/acme/adopt", json={"from_epoch": 1})
    assert resp.status_code == 403 and code(resp) == "TENANT_NOT_ACTIVE"
    assert placement.get("acme") is None  # nothing acquired


def test_adopt_with_tenants_table_down_is_500_not_503(worker, catalog, monkeypatch, placement):
    """503 would mean "still restoring" to the controller."""
    client, _replicator, _data = worker
    placement.release(placement.acquire("acme", "task-old", 30))

    def unreachable(_tenant):
        raise RuntimeError("dynamodb unreachable")

    monkeypatch.setattr(catalog, "get_status", unreachable)
    assert client.post("/tenants/acme/adopt", json={"from_epoch": 1}).status_code == 500


def test_provision_racing_a_delete_cannot_recreate_the_tenant(worker, set_status, placement):
    """A provision still inside CreateDb when the delete arrives: whichever takes the tenant
    lock second sees DELETING and backs off, so no lease or file survives."""
    client, _replicator, data = worker
    set_status("acme", "PROVISIONING")
    lock = main._lock_for("acme")
    lock.acquire()  # the delete holds the lock...
    result = {}
    provisioner = threading.Thread(target=lambda: result.update(resp=client.post("/tenants/acme")))
    provisioner.start()
    time.sleep(0.2)
    set_status("acme", "DELETING")  # ...after CP-04 marked the tenant DELETING
    lock.release()
    provisioner.join(timeout=5)
    assert result["resp"].status_code == 403
    assert placement.get("acme") is None and files(data) == []


# ---- the control plane's release_tenant Lambda against this endpoint --------------------------


@pytest.fixture
def release_tenant(worker, monkeypatch):
    spec = importlib.util.spec_from_file_location("release_tenant_under_test", RELEASE_TENANT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    client = worker[0]

    def http_delete(url, timeout):
        resp = client.delete(urlsplit(url).path)
        return resp.status_code, resp.content

    monkeypatch.setattr(module, "delete", http_delete)
    return module


def event(owner="10.0.0.5:8080", others=("10.0.0.6:8080",)):
    # Both addresses reach this one worker; what matters is how the answers are read.
    return {"tenant_id": "acme", "candidates": [owner, *others], "current_owner": owner}


def test_lambda_completes_against_the_owner(release_tenant, acme):
    out = release_tenant.lambda_handler(event())
    assert out == {"released": ["10.0.0.5:8080", "10.0.0.6:8080"], "unsupported": [], "skipped": []}


def test_lambda_fails_the_run_for_a_live_tenant(release_tenant, acme, set_status):
    set_status("acme", "ACTIVE")
    with pytest.raises(release_tenant.TenantNotDeleting):
        release_tenant.lambda_handler(event())


def test_lambda_retries_while_the_owner_is_restoring(release_tenant, set_status):
    set_status("acme", "DELETING")
    main._restoring.add("acme")
    with pytest.raises(release_tenant.WorkerUnavailable):
        release_tenant.lambda_handler(event(others=()))


def test_lambda_never_sees_unsupported_any_more(release_tenant, set_status):
    set_status("acme", "DELETING")
    out = release_tenant.lambda_handler(event())
    assert out["unsupported"] == [] and json.dumps(out)
