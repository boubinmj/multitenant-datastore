"""CP-05 provision step Lambdas: pick_owner (moto DynamoDB + fake ECS) and create_db (a local
HTTP server standing in for the worker API)."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import boto3
import pytest
from lambdas.provision import create_db, pick_owner
from moto import mock_aws

import control_plane.placement_table as placement_contract

REGION = "us-east-2"
PLACEMENT = "mtdb-dev-placement"
NOW_MS = 1_800_000_000_000


@pytest.mark.parametrize("module", [pick_owner, create_db])
def test_placement_attribute_names_match_cp03(module):
    assert module.TENANT_KEY == placement_contract.TENANT_KEY
    assert module.OWNER_TASK == placement_contract.OWNER_TASK
    assert module.LEASE_UNTIL == placement_contract.LEASE_UNTIL
    assert module.OWNER_ADDR == placement_contract.OWNER_ADDR
    if hasattr(module, "EPOCH"):
        assert module.EPOCH == placement_contract.EPOCH


# ---- pick_owner ---------------------------------------------------------------------------


class FakeEcs:
    """ListTasks / DescribeTasks for one service; `page_size` forces pagination."""

    def __init__(self, ips, page_size=100, stopped=()):
        self.tasks = {f"arn:aws:ecs:{REGION}:1:task/c/{i}": ip for i, ip in enumerate(ips)}
        self.stopped = set(stopped)
        self.page_size = page_size

    def list_tasks(self, cluster, serviceName, desiredStatus, nextToken=None):
        assert (cluster, serviceName, desiredStatus) == ("workers", "worker-svc", "RUNNING")
        arns = sorted(self.tasks)
        start = int(nextToken or 0)
        page = {"taskArns": arns[start : start + self.page_size]}
        if start + self.page_size < len(arns):
            page["nextToken"] = str(start + self.page_size)
        return page

    def describe_tasks(self, cluster, tasks):
        out = []
        for arn in tasks:
            ip = self.tasks[arn]
            out.append({
                "taskArn": arn,
                "lastStatus": "STOPPED" if ip in self.stopped else "RUNNING",
                "attachments": [{"type": "ElasticNetworkInterface", "details": [
                    {"name": "subnetId", "value": "subnet-1"},
                    {"name": "privateIPv4Address", "value": ip},
                ]}],
            })
        return {"tasks": out}


@pytest.fixture
def placement_table(monkeypatch):
    """moto placement table; both Lambdas read it with NOW_MS as the clock."""
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("PLACEMENT_TABLE_NAME", PLACEMENT)
    monkeypatch.setattr(pick_owner, "_now_ms", lambda: NOW_MS)
    monkeypatch.setattr(create_db, "_now_ms", lambda: NOW_MS)
    with mock_aws():
        client = boto3.client("dynamodb", region_name=REGION)
        client.create_table(
            TableName=PLACEMENT,
            KeySchema=[{"AttributeName": "tenant_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        monkeypatch.setattr(create_db, "dynamodb", client)
        yield client


@pytest.fixture
def placement(monkeypatch, placement_table):
    monkeypatch.setenv("WORKER_CLUSTER_NAME", "workers")
    monkeypatch.setenv("WORKER_SERVICE_NAME", "worker-svc")
    monkeypatch.setenv("WORKER_PORT", "8080")
    client = placement_table

    def use_ecs(ecs):
        monkeypatch.setattr(pick_owner, "aws", pick_owner.Aws(dynamodb=client, ecs=ecs))

    yield client, use_ecs


def _lease(client, tenant, addr, until_ms, epoch=1):
    client.put_item(TableName=PLACEMENT, Item={
        "tenant_id": {"S": tenant}, "owner_task": {"S": f"task-{addr}"},
        "owner_addr": {"S": addr}, "epoch": {"N": str(epoch)},
        "lease_until": {"N": str(until_ms)},
    })


def test_least_loaded_task_first(placement):
    client, use_ecs = placement
    use_ecs(FakeEcs(["10.0.0.1", "10.0.0.2", "10.0.0.3"]))
    _lease(client, "t-one", "10.0.0.1:8080", NOW_MS + 10_000)
    _lease(client, "t-two", "10.0.0.1:8080", NOW_MS + 10_000)
    _lease(client, "t-three", "10.0.0.3:8080", NOW_MS + 10_000)
    _lease(client, "t-old", "10.0.0.2:8080", NOW_MS - 1)  # expired: doesn't count

    out = pick_owner.lambda_handler({"tenant_id": "acme-corp"})
    assert out == {
        "candidates": ["10.0.0.2:8080", "10.0.0.3:8080", "10.0.0.1:8080"],
        "current_owner": None,
    }


def test_live_owner_goes_first(placement):
    client, use_ecs = placement
    use_ecs(FakeEcs(["10.0.0.1", "10.0.0.2"]))
    _lease(client, "acme-corp", "10.0.0.2:8080", NOW_MS + 10_000)

    out = pick_owner.lambda_handler({"tenant_id": "acme-corp"})
    assert out["current_owner"] == "10.0.0.2:8080"
    assert out["candidates"] == ["10.0.0.2:8080", "10.0.0.1:8080"]


def test_expired_or_released_owner_is_ignored(placement):
    client, use_ecs = placement
    use_ecs(FakeEcs(["10.0.0.1"]))
    _lease(client, "acme-corp", "10.0.0.9:8080", NOW_MS - 1)
    assert pick_owner.lambda_handler({"tenant_id": "acme-corp"})["current_owner"] is None

    client.put_item(TableName=PLACEMENT, Item={"tenant_id": {"S": "acme-corp"},
                                               "epoch": {"N": "4"}})  # released
    assert pick_owner.lambda_handler({"tenant_id": "acme-corp"})["candidates"] == [
        "10.0.0.1:8080"
    ]


def test_paginates_and_skips_stopped_tasks(placement):
    _client, use_ecs = placement
    ips = [f"10.0.0.{i}" for i in range(1, 8)]
    use_ecs(FakeEcs(ips, page_size=3, stopped={"10.0.0.4"}))
    out = pick_owner.lambda_handler({"tenant_id": "acme-corp"})
    assert out["candidates"] == [f"{ip}:8080" for ip in sorted(ips) if ip != "10.0.0.4"]


def test_no_tasks_raises_retryable_error(placement):
    _client, use_ecs = placement
    use_ecs(FakeEcs([]))
    with pytest.raises(pick_owner.NoWorkerAvailable):
        pick_owner.lambda_handler({"tenant_id": "acme-corp"})


def test_no_tasks_but_live_owner_still_returns_owner(placement):
    client, use_ecs = placement
    use_ecs(FakeEcs([]))
    _lease(client, "acme-corp", "10.0.0.5:8080", NOW_MS + 10_000)
    assert pick_owner.lambda_handler({"tenant_id": "acme-corp"})["candidates"] == [
        "10.0.0.5:8080"
    ]


# ---- create_db ----------------------------------------------------------------------------


def _worker(responses):
    """Start a fake worker. `responses`: tenant path -> (status, body). Returns (addr, calls)."""
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            calls.append(self.path)
            status, body = responses.get(self.path, (404, {"error": {"code": "NOT_FOUND"}}))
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
def workers():
    servers = []

    def start(responses):
        server, addr, calls = _worker(responses)
        servers.append(server)
        return addr, calls

    yield start
    for s in servers:
        s.shutdown()
        s.server_close()


def _closed_port() -> str:
    server = ThreadingHTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
    port = server.server_address[1]
    server.server_close()
    return f"127.0.0.1:{port}"


CREATED = (201, {"tenant_id": "acme-corp", "owner_task": "task-a", "owner_addr": "10.0.0.1:8080",
                 "epoch": 3})
EXISTS = (409, {"error": {"code": "TENANT_EXISTS", "message": "exists", "request_id": "r"}})
WRONG = (409, {"error": {"code": "WRONG_OWNER", "message": "no", "request_id": "r"}})


def test_created_on_first_candidate(workers):
    addr, calls = workers({"/tenants/acme-corp": CREATED})
    out = create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})
    assert out == {"owner_addr": "10.0.0.1:8080", "owner_task": "task-a", "epoch": 3,
                   "created": True}
    assert calls == ["/tenants/acme-corp"]


def test_existing_file_with_live_lease_counts_as_done(workers, placement_table):
    addr, _ = workers({"/tenants/acme-corp": EXISTS})
    _lease(placement_table, "acme-corp", addr, NOW_MS + 20_000, epoch=4)
    out = create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})
    assert out == {"owner_addr": addr, "owner_task": f"task-{addr}", "epoch": 4,
                   "created": False}


# Regression (PR #73 review): the worker answers TENANT_EXISTS as soon as the file exists,
# before it checks the lease. A leftover .db without a live lease must not count as placed,
# or the workflow would mark the tenant ACTIVE with nobody serving it.


def test_leftover_db_without_lease_is_not_success(workers, placement_table):
    addr, _ = workers({"/tenants/acme-corp": EXISTS})  # no placement item at all
    with pytest.raises(create_db.NoLiveLease):
        create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})


def test_leftover_db_with_released_lease_is_not_success(workers, placement_table):
    addr, _ = workers({"/tenants/acme-corp": EXISTS})
    placement_table.put_item(TableName=PLACEMENT, Item={"tenant_id": {"S": "acme-corp"},
                                                        "epoch": {"N": "4"}})
    with pytest.raises(create_db.NoLiveLease):
        create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})


@pytest.mark.parametrize(
    "lease_until",
    [NOW_MS - 1, NOW_MS + 1_000],  # expired; inside the worker's 2 s safety margin
)
def test_leftover_db_with_expiring_lease_is_not_success(workers, placement_table, lease_until):
    addr, _ = workers({"/tenants/acme-corp": EXISTS})
    _lease(placement_table, "acme-corp", addr, lease_until)
    with pytest.raises(create_db.NoLiveLease):
        create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})


def test_leftover_db_while_another_task_holds_lease_is_not_success(workers, placement_table):
    addr, _ = workers({"/tenants/acme-corp": EXISTS})
    _lease(placement_table, "acme-corp", "10.9.9.9:8080", NOW_MS + 20_000)
    with pytest.raises(create_db.NoLiveLease):
        create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})


def test_leftover_db_is_skipped_for_next_candidate(workers, placement_table):
    stale, stale_calls = workers({"/tenants/acme-corp": EXISTS})
    fresh, fresh_calls = workers({"/tenants/acme-corp": CREATED})
    _lease(placement_table, "acme-corp", stale, NOW_MS - 1)
    out = create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [stale, fresh]})
    assert out["created"] is True
    assert stale_calls == fresh_calls == ["/tenants/acme-corp"]


def test_unreachable_beats_stale_so_the_workflow_retries(workers, placement_table):
    stale, _ = workers({"/tenants/acme-corp": EXISTS})
    with pytest.raises(create_db.WorkerUnavailable):
        create_db.lambda_handler(
            {"tenant_id": "acme-corp", "candidates": [stale, _closed_port()]}
        )


def test_wrong_owner_moves_to_next_candidate(workers):
    busy, busy_calls = workers({"/tenants/acme-corp": WRONG})
    free, free_calls = workers({"/tenants/acme-corp": CREATED})
    out = create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [busy, free]})
    assert out["created"] is True
    assert busy_calls == free_calls == ["/tenants/acme-corp"]


def test_older_detail_error_shape_is_understood(workers, placement_table):
    addr, _ = workers({"/tenants/acme-corp": (409, {"detail": {"code": "TENANT_EXISTS"}})})
    _lease(placement_table, "acme-corp", addr, NOW_MS + 20_000)
    out = create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})
    assert out["created"] is False


def test_all_wrong_owner_is_not_retryable(workers):
    addr, _ = workers({"/tenants/acme-corp": WRONG})
    with pytest.raises(create_db.NoOwnerAccepted):
        create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})


def test_unreachable_or_5xx_is_retryable(workers):
    broken, _ = workers({"/tenants/acme-corp": (500, {"error": {"code": "INTERNAL"}})})
    with pytest.raises(create_db.WorkerUnavailable):
        create_db.lambda_handler(
            {"tenant_id": "acme-corp", "candidates": [_closed_port(), broken]}
        )


def test_unreachable_first_then_created(workers):
    addr, _ = workers({"/tenants/acme-corp": CREATED})
    out = create_db.lambda_handler(
        {"tenant_id": "acme-corp", "candidates": [_closed_port(), addr]}
    )
    assert out["created"] is True


@pytest.mark.parametrize("tenant_id", ["", "AB", "../etc", "acme/x", "a" * 41, None])
def test_rejects_bad_tenant_id(tenant_id):
    with pytest.raises(create_db.InvalidInput):
        create_db.lambda_handler({"tenant_id": tenant_id, "candidates": ["10.0.0.1:8080"]})


@pytest.mark.parametrize(
    "addr", ["http://10.0.0.1:8080", "10.0.0.1:8080/x", "10.0.0.1", "evil@10.0.0.1:80", 7]
)
def test_rejects_bad_address(addr):
    with pytest.raises(create_db.InvalidInput):
        create_db.lambda_handler({"tenant_id": "acme-corp", "candidates": [addr]})
