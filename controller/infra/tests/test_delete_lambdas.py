"""CP-06 delete step Lambdas: release_tenant (a local HTTP server standing in for the worker API)
and delete_backups (moto S3). ListWorkers is the CP-07 assign Lambda: test_placement_lambdas.py."""

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import boto3
import pytest
from lambdas.delete import delete_backups, release_tenant
from moto import mock_aws

import control_plane.delete_workflow as workflow

REGION = "us-east-2"
TENANT = "acme-corp"
BUCKET = "mtdb-tenant-data-test"
STORAGE_LAYOUT = (
    Path(__file__).resolve().parents[3]
    / "worker-cluster" / "infra" / "worker_cluster" / "storage_layout.py"
)


def test_tenants_prefix_matches_worker_storage_layout():
    text = STORAGE_LAYOUT.read_text()
    (prefix,) = re.findall(r'^TENANTS_PREFIX = "([^"]+)"', text, re.MULTILINE)
    assert delete_backups.TENANTS_PREFIX == prefix == workflow.TENANTS_PREFIX


# ---- release_tenant -----------------------------------------------------------------------


def _worker(status, body):
    """A fake worker answering every DELETE with (status, body). Returns (server, addr, calls)."""
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_DELETE(self):  # noqa: N802
            calls.append(self.path)
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"127.0.0.1:{server.server_address[1]}", calls


@pytest.fixture
def workers(monkeypatch):
    monkeypatch.setenv("WORKER_TIMEOUT_SECONDS", "2")
    monkeypatch.delenv("REQUIRE_WORKER_DELETE", raising=False)
    servers = []

    def start(status, body):
        server, addr, calls = _worker(status, body)
        servers.append(server)
        return addr, calls

    yield start
    for server in servers:
        server.shutdown()
        server.server_close()


OK = (200, {"tenant_id": TENANT, "released": True, "removed": True})
# What FastAPI answers today: POST exists on /tenants/{id}, DELETE does not.
NO_ENDPOINT = (405, {"detail": "Method Not Allowed"})


def _dead_addr():
    """An address nothing listens on (connection refused)."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
    addr = f"127.0.0.1:{server.server_address[1]}"
    server.server_close()
    return addr


def test_release_sends_delete_to_owner_and_every_task(workers):
    owner, owner_calls = workers(*OK)
    other, other_calls = workers(200, {"tenant_id": TENANT, "released": False, "removed": False})
    out = release_tenant.lambda_handler(
        {"tenant_id": TENANT, "candidates": [owner, other], "current_owner": owner}
    )
    assert out == {"released": [owner, other], "unsupported": [], "skipped": []}
    assert owner_calls == other_calls == [f"/tenants/{TENANT}"]


def test_owner_is_asked_even_if_not_a_candidate(workers):
    owner, calls = workers(*OK)
    out = release_tenant.lambda_handler(
        {"tenant_id": TENANT, "candidates": [], "current_owner": owner}
    )
    assert out["released"] == [owner] and calls


def test_no_workers_is_nothing_to_do():
    out = release_tenant.lambda_handler(
        {"tenant_id": TENANT, "candidates": [], "current_owner": None}
    )
    assert out == {"released": [], "unsupported": [], "skipped": []}


def test_worker_without_delete_endpoint_is_logged_and_skipped(workers):
    addr, _ = workers(*NO_ENDPOINT)
    out = release_tenant.lambda_handler(
        {"tenant_id": TENANT, "candidates": [addr], "current_owner": addr}
    )
    assert out == {"released": [], "unsupported": [addr], "skipped": []}


def test_404_without_error_code_also_means_no_endpoint(workers):
    addr, _ = workers(404, {"detail": "Not Found"})
    out = release_tenant.lambda_handler(
        {"tenant_id": TENANT, "candidates": [addr], "current_owner": None}
    )
    assert out["unsupported"] == [addr]


def test_missing_endpoint_fails_when_required(workers, monkeypatch):
    monkeypatch.setenv("REQUIRE_WORKER_DELETE", "true")
    addr, _ = workers(*NO_ENDPOINT)
    with pytest.raises(release_tenant.WorkerDeleteUnsupported):
        release_tenant.lambda_handler(
            {"tenant_id": TENANT, "candidates": [addr], "current_owner": addr}
        )


def test_unreachable_owner_is_retryable():
    dead = _dead_addr()
    with pytest.raises(release_tenant.WorkerUnavailable):
        release_tenant.lambda_handler(
            {"tenant_id": TENANT, "candidates": [dead], "current_owner": dead}
        )


def test_owner_5xx_is_retryable(workers):
    addr, _ = workers(503, {"error": {"code": "PLACEMENT_UNAVAILABLE"}})
    with pytest.raises(release_tenant.WorkerUnavailable):
        release_tenant.lambda_handler(
            {"tenant_id": TENANT, "candidates": [addr], "current_owner": addr}
        )


def test_unreachable_non_owner_is_skipped(workers):
    owner, _ = workers(*OK)
    dead = _dead_addr()
    out = release_tenant.lambda_handler(
        {"tenant_id": TENANT, "candidates": [owner, dead], "current_owner": owner}
    )
    assert out == {"released": [owner], "unsupported": [], "skipped": [dead]}


def test_worker_that_sees_another_status_stops_the_run(workers):
    addr, _ = workers(409, {"error": {"code": "TENANT_NOT_DELETING", "message": "x"}})
    with pytest.raises(release_tenant.TenantNotDeleting):
        release_tenant.lambda_handler(
            {"tenant_id": TENANT, "candidates": [addr], "current_owner": None}
        )


@pytest.mark.parametrize(
    "event",
    [
        {"tenant_id": "../etc", "candidates": []},
        {"tenant_id": TENANT, "candidates": ["http://evil.example/x"]},
        {"tenant_id": TENANT, "candidates": [], "current_owner": "evil.example/x:80"},
    ],
)
def test_rejects_bad_input(event):
    with pytest.raises(release_tenant.InvalidInput):
        release_tenant.lambda_handler(event)


# ---- delete_backups -----------------------------------------------------------------------


@pytest.fixture
def bucket(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("TENANT_BUCKET_NAME", BUCKET)
    with mock_aws():
        client = boto3.client("s3", region_name=REGION)
        client.create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION}
        )
        monkeypatch.setattr(delete_backups, "s3", client)
        yield client


def _put(client, *keys):
    for key in keys:
        client.put_object(Bucket=BUCKET, Key=key, Body=b"x")


def _keys(client):
    return sorted(o["Key"] for o in client.list_objects_v2(Bucket=BUCKET).get("Contents", []))


class _Context:
    def __init__(self, remaining_ms):
        self.remaining_ms = remaining_ms

    def get_remaining_time_in_millis(self):
        return self.remaining_ms


def test_deletes_every_generation_of_the_tenant_only(bucket):
    _put(
        bucket,
        f"tenants/{TENANT}/gen-1/ltx/0000.ltx",
        f"tenants/{TENANT}/gen-2/ltx/0001.ltx",
        f"tenants/{TENANT}/gen-2/ltx/0002.ltx",
        "tenants/acme-corp-2/gen-1/ltx/0000.ltx",  # shares the name as a prefix
        "tenants/acme/gen-1/ltx/0000.ltx",
        "migrations/v1/001.sql",
    )
    out = delete_backups.lambda_handler({"tenant_id": TENANT})
    assert out == {"deleted": 3, "done": True}
    assert _keys(bucket) == [
        "migrations/v1/001.sql",
        "tenants/acme-corp-2/gen-1/ltx/0000.ltx",
        "tenants/acme/gen-1/ltx/0000.ltx",
    ]


def test_nothing_to_delete_is_done(bucket):
    assert delete_backups.lambda_handler({"tenant_id": TENANT}) == {"deleted": 0, "done": True}


def test_pages_through_more_than_one_page(bucket, monkeypatch):
    monkeypatch.setattr(delete_backups, "PAGE", 2)
    _put(bucket, *[f"tenants/{TENANT}/gen-1/ltx/{i:04}.ltx" for i in range(5)])
    out = delete_backups.lambda_handler({"tenant_id": TENANT})
    assert out == {"deleted": 5, "done": True}
    assert _keys(bucket) == []


def test_stops_early_near_the_timeout_and_reports_not_done(bucket, monkeypatch):
    monkeypatch.setattr(delete_backups, "PAGE", 2)
    _put(bucket, *[f"tenants/{TENANT}/gen-1/ltx/{i:04}.ltx" for i in range(5)])
    out = delete_backups.lambda_handler({"tenant_id": TENANT}, _Context(remaining_ms=1000))
    assert out == {"deleted": 2, "done": False}
    # The next call (the workflow's loop) carries on.
    out = delete_backups.lambda_handler({"tenant_id": TENANT})
    assert out == {"deleted": 3, "done": True}


def test_s3_errors_fail_the_step(bucket, monkeypatch):
    _put(bucket, f"tenants/{TENANT}/gen-1/ltx/0000.ltx")
    real = bucket.delete_objects

    def partial(**kwargs):
        real(**kwargs)
        return {"Errors": [{"Key": "k", "Code": "AccessDenied"}]}

    monkeypatch.setattr(bucket, "delete_objects", partial)
    with pytest.raises(delete_backups.BackupDeleteFailed):
        delete_backups.lambda_handler({"tenant_id": TENANT})


@pytest.mark.parametrize("tenant_id", ["", "../x", "acme/corp", "A"])
def test_backups_rejects_bad_tenant_id(bucket, tenant_id):
    with pytest.raises(delete_backups.InvalidInput):
        delete_backups.lambda_handler({"tenant_id": tenant_id})
