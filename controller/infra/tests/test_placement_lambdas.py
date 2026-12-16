"""CP-07 placement Lambdas.

- assign and plan_rebalance: moto DynamoDB (placement + tenants tables), a fake ECS and a fake
  Step Functions client.
- move_tenant: local HTTP servers standing in for the source and target worker tasks, which
  play the drain / adopt side of the handshake (docs/interfaces/placement-controller.md).
"""

import json
import socket
import struct
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import boto3
import pytest
from lambdas.placement import assign, fleet, move_tenant, plan_rebalance
from moto import mock_aws

import control_plane.placement_table as placement_contract
import control_plane.tenants_table as tenants_contract

REGION = "us-east-2"
PLACEMENT = "mtdb-dev-placement"
TENANTS = "mtdb-dev-tenants"
NOW_MS = 1_800_000_000_000
LIVE = NOW_MS + 10_000
A, B, C = "10.0.0.1:8080", "10.0.0.2:8080", "10.0.0.3:8080"


def test_attribute_names_match_cp02_and_cp03():
    assert fleet.TENANT_KEY == placement_contract.TENANT_KEY == tenants_contract.TENANT_KEY
    assert fleet.OWNER_TASK == placement_contract.OWNER_TASK
    assert fleet.EPOCH == placement_contract.EPOCH
    assert fleet.LEASE_UNTIL == placement_contract.LEASE_UNTIL
    assert fleet.OWNER_ADDR == placement_contract.OWNER_ADDR
    assert fleet.STATUS == tenants_contract.STATUS_KEY
    assert plan_rebalance.ACTIVE == tenants_contract.ACTIVE


# ---- fakes and fixtures -------------------------------------------------------------------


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


class FakeSfn:
    def __init__(self, running=()):
        self.running = list(running)

    def list_executions(self, stateMachineArn, statusFilter, maxResults):
        assert statusFilter == "RUNNING"
        return {"executions": [{"executionArn": arn} for arn in self.running]}


@pytest.fixture
def tables(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("PLACEMENT_TABLE_NAME", PLACEMENT)
    monkeypatch.setenv("TENANTS_TABLE_NAME", TENANTS)
    monkeypatch.setenv("WORKER_CLUSTER_NAME", "workers")
    monkeypatch.setenv("WORKER_SERVICE_NAME", "worker-svc")
    monkeypatch.setenv("WORKER_PORT", "8080")
    monkeypatch.setenv("REBALANCE_STATE_MACHINE_ARN", "arn:aws:states:us-east-2:1:stateMachine:rb")
    monkeypatch.setattr(fleet, "now_ms", lambda: NOW_MS)
    with mock_aws():
        client = boto3.client("dynamodb", region_name=REGION)
        for name in (PLACEMENT, TENANTS):
            client.create_table(
                TableName=name,
                KeySchema=[{"AttributeName": "tenant_id", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )

        def use(ecs, sfn=None):
            monkeypatch.setattr(
                fleet, "aws", fleet.Aws(dynamodb=client, ecs=ecs, stepfunctions=sfn or FakeSfn())
            )

        yield client, use


def _lease(client, tenant, addr, until_ms=LIVE, epoch=1, status="ACTIVE"):
    client.put_item(TableName=PLACEMENT, Item={
        "tenant_id": {"S": tenant}, "owner_task": {"S": f"task-{addr}"},
        "owner_addr": {"S": addr}, "epoch": {"N": str(epoch)},
        "lease_until": {"N": str(until_ms)},
    })
    if status:
        client.put_item(TableName=TENANTS, Item={
            "tenant_id": {"S": tenant}, "status": {"S": status},
        })


def _ips(*addrs):
    return [a.split(":")[0] for a in addrs]


# ---- assign -------------------------------------------------------------------------------


def test_assign_least_loaded_task_first(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B, C)))
    _lease(client, "t-one", A)
    _lease(client, "t-two", A)
    _lease(client, "t-three", C)
    _lease(client, "t-old", B, until_ms=NOW_MS - 1)  # expired: doesn't count

    out = assign.lambda_handler({"tenant_id": "acme-corp"})
    assert out == {"candidates": [B, C, A], "current_owner": None, "load": {B: 0, C: 1, A: 2}}


def test_assign_live_owner_goes_first(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    _lease(client, "acme-corp", B)

    out = assign.lambda_handler({"tenant_id": "acme-corp"})
    assert out["current_owner"] == B
    assert out["candidates"] == [B, A]


def test_assign_ignores_expired_or_released_owner(tables):
    client, use = tables
    use(FakeEcs(_ips(A)))
    _lease(client, "acme-corp", "10.0.0.9:8080", until_ms=NOW_MS - 1)
    assert assign.lambda_handler({"tenant_id": "acme-corp"})["current_owner"] is None

    client.put_item(TableName=PLACEMENT, Item={"tenant_id": {"S": "acme-corp"},
                                               "epoch": {"N": "4"}})  # released
    assert assign.lambda_handler({"tenant_id": "acme-corp"})["candidates"] == [A]


def test_assign_paginates_and_skips_stopped_tasks(tables):
    _client, use = tables
    ips = [f"10.0.0.{i}" for i in range(1, 8)]
    use(FakeEcs(ips, page_size=3, stopped={"10.0.0.4"}))
    out = assign.lambda_handler({"tenant_id": "acme-corp"})
    assert out["candidates"] == [f"{ip}:8080" for ip in sorted(ips) if ip != "10.0.0.4"]


def test_assign_no_tasks_raises_retryable_error(tables):
    _client, use = tables
    use(FakeEcs([]))
    with pytest.raises(assign.NoWorkerAvailable):
        assign.lambda_handler({"tenant_id": "acme-corp"})


def test_assign_no_tasks_but_live_owner_still_returns_owner(tables):
    client, use = tables
    use(FakeEcs([]))
    _lease(client, "acme-corp", "10.0.0.5:8080")
    assert assign.lambda_handler({"tenant_id": "acme-corp"})["candidates"] == ["10.0.0.5:8080"]


def test_assign_error_name_matches_provision_retry():
    # provision_workflow.py retries PickOwner on this exact error name.
    assert assign.NoWorkerAvailable.__name__ == "NoWorkerAvailable"


# ---- plan_rebalance -----------------------------------------------------------------------


def _plan(**options):
    return plan_rebalance.lambda_handler({"input": options, "execution_id": "me"})


def test_plan_moves_from_busiest_to_idlest(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    for i in range(4):
        _lease(client, f"t-{i}", A, epoch=7)

    out = _plan()
    assert out["skipped"] is None
    assert out["dry_run"] is False
    assert out["load"] == {A: 4, B: 0}
    assert out["load_after"] == {A: 2, B: 2}
    assert out["moves"] == [
        {"tenant_id": "t-0", "from_addr": A, "from_task": f"task-{A}", "from_epoch": 7,
         "to_addr": B},
        {"tenant_id": "t-1", "from_addr": A, "from_task": f"task-{A}", "from_epoch": 7,
         "to_addr": B},
    ]


def test_plan_only_moves_active_tenants(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    _lease(client, "t-prov", A, status="PROVISIONING")
    _lease(client, "t-susp", A, status="SUSPENDED")
    _lease(client, "t-del", A, status="DELETING")
    _lease(client, "t-norow", A, status=None)
    _lease(client, "t-act", A)

    out = _plan()
    assert [m["tenant_id"] for m in out["moves"]] == ["t-act"]
    assert out["load"] == {A: 5, B: 0}


def test_plan_ignores_leases_on_tasks_that_are_not_running(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B), stopped={"10.0.0.2"}))
    for i in range(4):
        _lease(client, f"t-{i}", A)
    _lease(client, "t-dead", "10.0.0.9:8080")  # task gone: CP-08 failover's job

    out = _plan()
    assert out["moves"] == []  # only one running task
    assert out["load"] == {A: 4}


def test_plan_ignores_expired_leases(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    for i in range(4):
        _lease(client, f"t-{i}", A, until_ms=NOW_MS - 1)
    assert _plan()["moves"] == []


def test_plan_respects_max_moves_and_threshold(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    for i in range(10):
        _lease(client, f"t-{i:02d}", A)
    assert len(_plan(max_moves=2)["moves"]) == 2
    assert _plan(threshold=11)["moves"] == []
    assert _plan(max_moves=0)["moves"] == []


def test_plan_dry_run_still_returns_the_plan(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    for i in range(4):
        _lease(client, f"t-{i}", A)
    out = _plan(dry_run=True)
    assert out["dry_run"] is True
    assert len(out["moves"]) == 2


def test_plan_skips_while_another_run_is_going(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)), FakeSfn(running=["me", "other"]))
    for i in range(4):
        _lease(client, f"t-{i}", A)
    out = _plan()
    assert out["skipped"] == "another rebalance run is in progress"
    assert out["moves"] == []


def test_plan_own_run_does_not_count_as_another(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)), FakeSfn(running=["me"]))
    for i in range(4):
        _lease(client, f"t-{i}", A)
    assert len(_plan()["moves"]) == 2


@pytest.mark.parametrize(
    "options",
    [{"max_moves": -1}, {"max_moves": 21}, {"max_moves": "3"}, {"threshold": 1},
     {"max_moves": True}],
)
def test_plan_rejects_bad_options(tables, options):
    _client, use = tables
    use(FakeEcs(_ips(A, B)))
    with pytest.raises(ValueError):
        _plan(**options)


def test_plan_batches_status_reads_over_100_tenants(tables):
    client, use = tables
    use(FakeEcs(_ips(A, B)))
    for i in range(130):
        _lease(client, f"t-{i:03d}", A)
    out = _plan(max_moves=20)
    assert out["load"] == {A: 130, B: 0}
    assert len(out["moves"]) == 20


# ---- move_tenant: the drain handshake -----------------------------------------------------


class FakeWorker:
    """A worker task. `routes`: path -> (status, body) or a callable(body) -> (status, body).
    Records every call as (path, json body)."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []
        worker = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):  # noqa: N802
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
                worker.calls.append((self.path, body))
                route = worker.routes.get(self.path, (404, {"error": {"code": "NOT_FOUND"}}))
                status, out = route(body) if callable(route) else route
                data = json.dumps(out).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addr = f"127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def paths(self):
        return [path for path, _ in self.calls]


@pytest.fixture
def worker():
    started = []

    def start(routes):
        w = FakeWorker(routes)
        started.append(w)
        return w

    yield start
    for w in started:
        w.server.shutdown()
        w.server.server_close()


def _closed_port() -> str:
    server = ThreadingHTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
    port = server.server_address[1]
    server.server_close()
    return f"127.0.0.1:{port}"


class Clock:
    """Fake time for the rollback wait: sleeping just moves the clock."""

    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(move_tenant, "_monotonic", c.monotonic)
    monkeypatch.setattr(move_tenant, "_sleep", c.sleep)
    return c


DRAIN = "/tenants/acme-corp/drain"
ADOPT = "/tenants/acme-corp/adopt"
EPOCH = 4
RELEASED = (200, {"tenant_id": "acme-corp", "epoch": EPOCH, "released": True})
WRONG = (409, {"error": {"code": "WRONG_OWNER", "message": "no", "request_id": "r"}})


def _adopted(epoch):
    return (200, {"tenant_id": "acme-corp", "epoch": epoch, "owner_task": "t",
                  "owner_addr": "x:1"})


def _move(source, target, epoch=EPOCH):
    return move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": source, "from_task": "task-src",
        "from_epoch": epoch, "to_addr": target,
    })


def test_move_drains_then_adopts_with_epoch_plus_one(worker):
    source = worker({DRAIN: RELEASED})
    target = worker({ADOPT: _adopted(EPOCH + 1)})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.MOVED
    assert out["epoch"] == EPOCH + 1
    assert source.calls == [(DRAIN, {"epoch": EPOCH})]
    assert target.calls == [(ADOPT, {"from_epoch": EPOCH})]


def test_move_stops_when_source_no_longer_holds_the_epoch(worker):
    source = worker({DRAIN: WRONG})
    target = worker({ADOPT: _adopted(EPOCH + 1)})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.OWNER_CHANGED
    assert target.calls == []  # never adopted


def test_move_leaves_tenant_on_source_when_drain_is_refused(worker):
    source = worker({DRAIN: (503, {"error": {"code": "PLACEMENT_UNAVAILABLE"}})})
    target = worker({ADOPT: _adopted(EPOCH + 1)})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.DRAIN_REFUSED
    assert "PLACEMENT_UNAVAILABLE" in out["detail"]
    assert source.paths() == [DRAIN]  # no adopt back: it never released
    assert target.calls == []


def test_move_rolls_back_to_source_when_target_fails(worker):
    source = worker({DRAIN: RELEASED, ADOPT: _adopted(EPOCH + 1)})
    target = worker({ADOPT: (500, {"error": {"code": "RESTORE_FAILED"}})})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ROLLED_BACK
    assert out["epoch"] == EPOCH + 1  # the source re-acquired: still a new epoch
    assert source.calls == [(DRAIN, {"epoch": EPOCH}), (ADOPT, {"from_epoch": EPOCH})]
    assert "RESTORE_FAILED" in out["detail"]


def test_move_rolls_back_when_target_is_unreachable(worker):
    source = worker({DRAIN: RELEASED, ADOPT: _adopted(EPOCH + 1)})
    out = _move(source.addr, _closed_port())
    assert out["outcome"] == move_tenant.ROLLED_BACK


def test_drain_without_answer_asks_source_to_adopt_back(worker):
    # The drain may or may not have released. Adopt is idempotent on the source: if it still
    # holds the lease it answers with the same epoch.
    target = worker({ADOPT: _adopted(EPOCH + 1)})
    out = _move(_closed_port(), target.addr)
    assert out["outcome"] == move_tenant.ORPHANED  # the source is gone too
    assert target.calls == []


def test_drain_without_answer_then_source_keeps_its_lease(worker, monkeypatch):
    source = worker({ADOPT: _adopted(EPOCH)})  # still holds epoch 4
    real_post = move_tenant.post_json

    def drain_times_out(url, body, timeout):
        if url.endswith("/drain"):
            raise move_tenant.NoAnswer("timed out")
        return real_post(url, body, timeout)

    monkeypatch.setattr(move_tenant, "post_json", drain_times_out)
    target = worker({ADOPT: _adopted(EPOCH + 1)})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ROLLED_BACK
    assert out["epoch"] == EPOCH
    assert target.calls == []


def test_move_orphaned_when_nobody_adopts(worker):
    source = worker({DRAIN: RELEASED, ADOPT: (500, {})})
    target = worker({ADOPT: (500, {})})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ORPHANED


def test_someone_else_acquired_after_the_drain(worker):
    source = worker({DRAIN: RELEASED})
    target = worker({ADOPT: WRONG})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.OWNER_CHANGED
    assert source.paths() == [DRAIN]


def test_unexpected_epoch_from_target_is_still_a_move(worker):
    source = worker({DRAIN: RELEASED})
    target = worker({ADOPT: _adopted(EPOCH + 2)})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.MOVED
    assert out["epoch"] == EPOCH + 2


def test_repeated_move_after_success_does_nothing(worker):
    # Step Functions may retry the step after a Lambda service error. The source answers the
    # second drain with WRONG_OWNER (it no longer holds epoch 4), so nothing moves twice.
    held = {"epoch": EPOCH}

    def drain(body):
        if body["epoch"] != held["epoch"]:
            return WRONG
        held["epoch"] = None
        return RELEASED

    source = worker({DRAIN: drain})
    target = worker({ADOPT: _adopted(EPOCH + 1)})
    assert _move(source.addr, target.addr)["outcome"] == move_tenant.MOVED
    assert _move(source.addr, target.addr)["outcome"] == move_tenant.OWNER_CHANGED
    assert len(target.calls) == 1


def test_drain_answer_must_say_released(worker):
    source = worker({DRAIN: (200, {"released": False})})
    target = worker({ADOPT: _adopted(EPOCH + 1)})
    assert _move(source.addr, target.addr)["outcome"] == move_tenant.DRAIN_REFUSED
    assert target.calls == []


@pytest.mark.parametrize(
    "change",
    [
        {"tenant_id": "../etc"},
        {"tenant_id": None},
        {"from_addr": "http://10.0.0.1:8080"},
        {"to_addr": "10.0.0.1:8080/x"},
        {"to_addr": A},  # same as from_addr
        {"from_epoch": 0},
        {"from_epoch": "4"},
        {"from_epoch": True},
    ],
)
def test_move_rejects_bad_input(change):
    event = {"tenant_id": "acme-corp", "from_addr": A, "from_task": "t", "from_epoch": 4,
             "to_addr": B, **change}
    with pytest.raises(move_tenant.InvalidInput):
        move_tenant.lambda_handler(event)


# ---- move_tenant: target times out while still holding the lease --------------------------


class World:
    """In-memory placement of one tenant and two workers, for races the HTTP fakes can't show.

    The source released epoch 4 on drain. The target's adopt acquired the lease (epoch 5) but
    its restore takes `restore_seconds`; the controller's HTTP call times out first. `outcome`
    is what the restore does in the end: "ok" (target keeps the lease) or "fail" (it releases).
    As in the worker contract, a repeat adopt on the target while its restore is still running
    answers 503: it holds the lease but is not serving yet.
    Every call is logged as (time, worker, path).
    """

    def __init__(self, clock, restore_seconds, outcome):
        self.clock = clock
        self.restore_seconds = restore_seconds
        self.outcome = outcome
        self.holder = None  # None | "source" | "target"
        self.epoch = EPOCH
        self.target_since = None
        self.calls = []
        self.acquires = []  # (time, worker) for every lease acquire
        self.after_call = None  # optional hook, run after each call is answered

    def _settle(self):
        """Apply the target's restore result once its time is up."""
        if self.holder == "target" and self.target_since is not None:
            if self.clock.now - self.target_since >= self.restore_seconds:
                self.target_since = None
                if self.outcome == "fail":
                    self.holder = None  # restore failed: lease released, epoch stays
                # "ok": keeps the lease

    def post(self, url, body, timeout):
        try:
            return self._post(url, body, timeout)
        finally:
            if self.after_call:
                self.after_call(url, body)

    def _post(self, url, body, timeout):
        self._settle()
        worker = "source" if "10.0.0.1" in url else "target"
        path = "/" + url.split("/", 3)[3]
        self.calls.append((self.clock.now, worker, path))
        if path.endswith("/drain"):
            self.holder = None  # released; epoch stays 4
            return 200, {"released": True, "epoch": EPOCH}
        # adopt
        if self.holder == worker:
            if worker == "target" and self.target_since is not None:
                return 503, {"error": {"code": "RESTORE_IN_PROGRESS"}}
            return 200, {"epoch": self.epoch}  # idempotent
        if self.holder is not None or body.get("check_only"):
            # check_only never acquires: "I don't hold it" is WRONG_OWNER.
            return 409, {"error": {"code": "WRONG_OWNER"}}
        self.epoch += 1
        self.holder = worker
        self.acquires.append((self.clock.now, worker))
        if worker == "target":
            self.target_since = self.clock.now
            if self.restore_seconds > timeout:
                raise move_tenant.NoAnswer("timed out")
            self._settle()
            if self.holder is None:
                return 500, {"error": {"code": "RESTORE_FAILED"}}
        return 200, {"epoch": self.epoch}


def _move_in(world, monkeypatch):
    monkeypatch.setattr(move_tenant, "post_json", world.post)
    return move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": "10.0.0.1:8080", "from_task": "task-src",
        "from_epoch": EPOCH, "to_addr": "10.0.0.2:8080",
    })


def test_timeout_then_target_releases_after_failed_restore_rolls_back_to_source(
    clock, monkeypatch
):
    # The target took the lease and is still restoring when the 120 s call times out. The first
    # adopt-back gets WRONG_OWNER; 150 s in, the restore fails and the lease is released.
    world = World(clock, restore_seconds=150, outcome="fail")
    out = _move_in(world, monkeypatch)

    assert out["outcome"] == move_tenant.ROLLED_BACK
    assert world.holder == "source"
    assert out["epoch"] == world.epoch == EPOCH + 2  # target acquired once, source again
    source_adopts = [c for c in world.calls if c[1] == "source" and c[2].endswith("/adopt")]
    assert len(source_adopts) > 1  # WRONG_OWNER did not end the recovery
    assert not any(w == "target" for _, w, p in world.calls[2:])  # target not probed


def test_timeout_then_target_finishes_restore_late_counts_as_moved(clock, monkeypatch):
    world = World(clock, restore_seconds=150, outcome="ok")
    out = _move_in(world, monkeypatch)

    assert out["outcome"] == move_tenant.MOVED
    assert out["epoch"] == EPOCH + 1
    assert "late" in out["detail"]
    assert world.holder == "target"


def _reconcile_in(world, monkeypatch, pending):
    monkeypatch.setattr(move_tenant, "post_json", world.post)
    return move_tenant.lambda_handler(pending)


def test_restore_outlasting_the_window_is_pending_not_orphaned(clock, monkeypatch):
    # The restore is still running when the window ends: the final adopt on the target gets
    # 503. Nobody can say yet whether it will serve or release, so the move stays open.
    world = World(clock, restore_seconds=10_000, outcome="fail")
    out = _move_in(world, monkeypatch)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert out["reconcile_more"] is True
    assert out["target_asked"] is True
    assert out["reconcile_attempts"] == 0
    assert "target is still restoring" in out["detail"]
    assert world.holder == "target"


@pytest.mark.parametrize("ending", ["ok", "fail"])
def test_reconcile_while_still_restoring_stays_pending(clock, monkeypatch, ending):
    world = World(clock, restore_seconds=10_000, outcome=ending)
    out = _move_in(world, monkeypatch)
    clock.sleep(30)
    again = _reconcile_in(world, monkeypatch, out)
    assert again["outcome"] == move_tenant.ADOPT_PENDING
    assert again["reconcile_attempts"] == 1
    assert again["reconcile_more"] is True
    assert again["detail"].count("; reconcile") == 1


def test_late_restore_success_after_the_window_is_reconciled_as_moved(clock, monkeypatch):
    world = World(clock, restore_seconds=10_000, outcome="ok")
    out = _move_in(world, monkeypatch)
    assert out["outcome"] == move_tenant.ADOPT_PENDING

    clock.sleep(10_000)  # the restore finishes and the target serves
    calls_before = len(world.calls)
    done = _reconcile_in(world, monkeypatch, out)
    assert done["outcome"] == move_tenant.MOVED
    assert done["epoch"] == EPOCH + 1
    assert done["reconcile_more"] is False
    assert world.holder == "target"
    # Source asked first (WRONG_OWNER: the target holds it), then the target.
    assert [w for _, w, _ in world.calls[calls_before:]] == ["source", "target"]


def test_late_restore_failure_after_the_window_is_reclaimed_by_the_source(clock, monkeypatch):
    world = World(clock, restore_seconds=10_000, outcome="fail")
    out = _move_in(world, monkeypatch)
    assert out["outcome"] == move_tenant.ADOPT_PENDING

    clock.sleep(10_000)  # the restore fails and the target releases the lease
    calls_before = len(world.calls)
    done = _reconcile_in(world, monkeypatch, out)
    assert done["outcome"] == move_tenant.ROLLED_BACK
    assert world.holder == "source"
    assert done["epoch"] == world.epoch == EPOCH + 2
    assert "source took it back" in done["detail"]
    # The released target is never asked to adopt (and restore) again.
    assert [w for _, w, _ in world.calls[calls_before:]] == ["source"]


def test_reconcile_stops_after_max_attempts(clock, monkeypatch):
    monkeypatch.setenv("RECONCILE_MAX_ATTEMPTS", "2")
    world = World(clock, restore_seconds=10_000, outcome="ok")
    out = _move_in(world, monkeypatch)
    for expected_more in (True, False):
        out = _reconcile_in(world, monkeypatch, out)
        assert out["outcome"] == move_tenant.ADOPT_PENDING
        assert out["reconcile_more"] is expected_more
    assert out["reconcile_attempts"] == 2


def test_final_target_503_is_pending_over_http(worker):
    source = worker({DRAIN: RELEASED, ADOPT: WRONG})
    target = worker({ADOPT: (503, {"error": {"code": "RESTORE_IN_PROGRESS"}})})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert "target is still restoring" in out["detail"]


def test_reconcile_sees_a_third_owner(worker):
    source = worker({ADOPT: WRONG})
    target = worker({ADOPT: WRONG})
    pending = {"tenant_id": "acme-corp", "from_addr": source.addr, "from_task": "task-src",
               "from_epoch": EPOCH, "to_addr": target.addr, "outcome": "adopt_pending",
               "epoch": None, "detail": "x", "target_asked": True, "reconcile_attempts": 3,
               "reconcile_more": True}
    out = move_tenant.lambda_handler(pending)
    assert out["outcome"] == move_tenant.OWNER_CHANGED
    assert out["reconcile_attempts"] == 4


def test_reconcile_does_not_ask_a_target_that_was_never_asked(worker):
    source = worker({ADOPT: WRONG})
    target = worker({ADOPT: _adopted(EPOCH + 1)})
    pending = {"tenant_id": "acme-corp", "from_addr": source.addr, "from_task": "task-src",
               "from_epoch": EPOCH, "to_addr": target.addr, "outcome": "adopt_pending",
               "detail": "x", "target_asked": False, "reconcile_attempts": 0}
    out = move_tenant.lambda_handler(pending)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert target.calls == []


def test_target_wrong_owner_ends_the_move_without_waiting(clock, monkeypatch):
    def always_wrong(url, body, timeout):
        if url.endswith("/drain"):
            return 200, {"released": True}
        return 409, {"error": {"code": "WRONG_OWNER"}}

    monkeypatch.setattr(move_tenant, "post_json", always_wrong)
    out = move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": A, "from_task": "t", "from_epoch": EPOCH,
        "to_addr": B,
    })
    # The target's WRONG_OWNER on the first adopt: another task owns it, nothing to wait for.
    assert out["outcome"] == move_tenant.OWNER_CHANGED
    assert clock.now == 0


def test_rollback_gives_up_after_the_window_when_nobody_owns_it(clock, monkeypatch):
    def script(url, body, timeout):
        if url.endswith("/drain"):
            return 200, {"released": True}
        if "10.0.0.2" in url:  # target: down, the request never reaches it
            raise move_tenant.NoAnswer("refused", maybe_received=False)
        return 409, {"error": {"code": "WRONG_OWNER"}}  # source: someone holds it

    monkeypatch.setattr(move_tenant, "post_json", script)
    out = move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": "10.0.0.1:8080", "from_task": "t",
        "from_epoch": EPOCH, "to_addr": "10.0.0.2:8080",
    })
    assert out["outcome"] == move_tenant.ORPHANED
    assert "kept failing" in out["detail"]
    assert 150 <= clock.now <= 190  # waited about the window, not forever


# ---- move_tenant: a timeout is not a "no" ------------------------------------------------


def test_final_target_probe_that_times_out_is_pending_not_orphaned(clock, monkeypatch):
    # The target's first adopt fails, the source never gets the tenant back, and the final
    # adopt on the target times out. It may hold the lease, or that very adopt may have taken
    # it and started a restore: unknown, so reconcile it instead of calling it orphaned.
    def script(url, body, timeout):
        if url.endswith("/drain"):
            return 200, {"released": True}
        if "10.0.0.2" in url:  # target
            if not any("10.0.0.2" in u for u in seen):
                seen.append(url)
                return 500, {"error": {"code": "RESTORE_FAILED"}}
            raise move_tenant.NoAnswer("timed out")
        return 409, {"error": {"code": "WRONG_OWNER"}}  # source: someone holds it

    seen = []
    monkeypatch.setattr(move_tenant, "post_json", script)
    out = move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": "10.0.0.1:8080", "from_task": "t",
        "from_epoch": EPOCH, "to_addr": "10.0.0.2:8080",
    })
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert out["reconcile_more"] is True
    assert "target did not answer its last adopt" in out["detail"]


def test_source_adopt_back_that_times_out_is_pending(clock, monkeypatch):
    # The drain got no answer (target never asked) and every adopt-back on the source times
    # out: the source may have re-acquired and be restoring.
    def script(url, body, timeout):
        raise move_tenant.NoAnswer("timed out")

    monkeypatch.setattr(move_tenant, "post_json", script)
    out = move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": "10.0.0.1:8080", "from_task": "t",
        "from_epoch": EPOCH, "to_addr": "10.0.0.2:8080",
    })
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert out["target_asked"] is False
    assert "source did not answer" in out["detail"]


def test_reconcile_keeps_a_timed_out_target_pending(clock, monkeypatch):
    def script(url, body, timeout):
        if "10.0.0.2" in url:
            raise move_tenant.NoAnswer("timed out")
        return 409, {"error": {"code": "WRONG_OWNER"}}

    monkeypatch.setattr(move_tenant, "post_json", script)
    out = move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": "10.0.0.1:8080", "from_task": "t",
        "from_epoch": EPOCH, "to_addr": "10.0.0.2:8080", "outcome": "adopt_pending",
        "detail": "x", "target_asked": True, "reconcile_attempts": 0,
    })
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert out["reconcile_attempts"] == 1


def test_post_json_marks_a_timeout_but_not_a_refused_connection():
    release = threading.Event()

    class Slow(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            release.wait(5)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Slow)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(move_tenant.NoAnswer) as slow:
            move_tenant.post_json(
                f"http://127.0.0.1:{server.server_address[1]}/x", {}, timeout=0.2
            )
        assert slow.value.maybe_received is True
    finally:
        release.set()
        server.shutdown()
        server.server_close()

    with pytest.raises(move_tenant.NoAnswer) as refused:
        move_tenant.post_json(f"http://{_closed_port()}/x", {}, timeout=1)
    assert refused.value.maybe_received is False


# ---- move_tenant: a reset after the request went out is not a "no" either -----------------


class DroppingWorker:
    """Reads each request, then breaks the connection instead of answering.

    `how`: "reset" (RST), "close" (closed with no answer), "partial" (200 headers promising a
    body that never comes) or "partial_error" (the same with 503 headers, read by urllib's
    HTTPError path). `answers` are sent, in order, before it starts dropping.
    """

    def __init__(self, how, answers=()):
        self.how = how
        self.answers = list(answers)
        self.calls = 0
        self.sock = socket.create_server(("127.0.0.1", 0))
        self.addr = f"127.0.0.1:{self.sock.getsockname()[1]}"
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            with conn:
                head = b""
                while b"\r\n\r\n" not in head:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    head += chunk
                length = 0
                for line in head.split(b"\r\n"):
                    if line.lower().startswith(b"content-length:"):
                        length = int(line.split(b":")[1])
                body = head.split(b"\r\n\r\n", 1)[-1]
                while len(body) < length:
                    body += conn.recv(4096)
                self.calls += 1  # the worker got the whole request
                if self.answers:
                    status, out = self.answers.pop(0)
                    data = json.dumps(out).encode()
                    conn.sendall(b"HTTP/1.1 %d X\r\nContent-Length: %d\r\n"
                                 b"Connection: close\r\n\r\n%s" % (status, len(data), data))
                elif self.how == "reset":
                    conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                                    struct.pack("ii", 1, 0))
                elif self.how == "partial":
                    conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                elif self.how == "partial_error":
                    conn.sendall(b"HTTP/1.1 503 Service Unavailable\r\n"
                                 b"Content-Length: 100\r\n\r\n{\"error\"")

    def close(self):
        self.sock.close()


@pytest.fixture
def dropping():
    started = []

    def start(how, answers=()):
        w = DroppingWorker(how, answers)
        started.append(w)
        return w

    yield start
    for w in started:
        w.close()


@pytest.mark.parametrize("how", ["reset", "close", "partial", "partial_error"])
def test_post_json_marks_a_broken_reply_as_maybe_received(dropping, how):
    w = dropping(how)
    with pytest.raises(move_tenant.NoAnswer) as e:
        move_tenant.post_json(f"http://{w.addr}/tenants/acme-corp/adopt", {}, timeout=2)
    assert e.value.maybe_received is True
    assert w.calls == 1


def test_refused_adopt_is_still_a_plain_failure():
    assert move_tenant._adopt(_closed_port(), "acme-corp", EPOCH, 1)[0] == "failed"


@pytest.mark.parametrize("how", ["reset", "close", "partial", "partial_error"])
def test_final_target_probe_reset_mid_response_is_pending(worker, dropping, how):
    # The first adopt on the target fails cleanly; the final probe reaches the target, which
    # may then take the lease and start a restore, but the connection breaks before the reply.
    source = worker({DRAIN: RELEASED, ADOPT: WRONG})
    target = dropping(how, answers=[(500, {"error": {"code": "RESTORE_FAILED"}})])
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert out["reconcile_more"] is True
    assert "target did not answer its last adopt" in out["detail"]
    assert target.calls == 2


def test_final_target_probe_refused_is_still_orphaned(worker):
    source = worker({DRAIN: RELEASED, ADOPT: WRONG})
    out = _move(source.addr, _closed_port())
    assert out["outcome"] == move_tenant.ORPHANED


def test_source_adopt_back_reset_mid_response_is_pending(worker, dropping, monkeypatch):
    # The drain got no answer, so the target is never asked; every adopt-back on the source
    # reaches it but the connection resets. The source may have re-acquired.
    source = dropping("reset")
    real_post = move_tenant.post_json

    def drain_times_out(url, body, timeout):
        if url.endswith("/drain"):
            raise move_tenant.NoAnswer("timed out")
        return real_post(url, body, timeout)

    monkeypatch.setattr(move_tenant, "post_json", drain_times_out)
    target = worker({ADOPT: _adopted(EPOCH + 1)})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert "source did not answer its last adopt" in out["detail"]
    assert target.calls == []


def test_source_adopt_back_refused_is_still_orphaned(worker, monkeypatch):
    real_post = move_tenant.post_json

    def drain_times_out(url, body, timeout):
        if url.endswith("/drain"):
            raise move_tenant.NoAnswer("timed out")
        return real_post(url, body, timeout)

    monkeypatch.setattr(move_tenant, "post_json", drain_times_out)
    out = _move(_closed_port(), worker({}).addr)
    assert out["outcome"] == move_tenant.ORPHANED


@pytest.mark.parametrize("who", ["source", "target"])
def test_reconcile_reset_mid_response_stays_pending(worker, dropping, who):
    broken = dropping("reset")
    source = broken if who == "source" else worker({ADOPT: WRONG})
    target = broken if who == "target" else worker({ADOPT: _adopted(EPOCH + 1)})
    out = move_tenant.lambda_handler({
        "tenant_id": "acme-corp", "from_addr": source.addr, "from_task": "t",
        "from_epoch": EPOCH, "to_addr": target.addr, "outcome": "adopt_pending",
        "detail": "x", "target_asked": True, "reconcile_attempts": 0,
    })
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert out["reconcile_attempts"] == 1
    assert "no reply" in out["detail"]


# ---- move_tenant: the controller never makes a released target restore again --------------


def test_reconcile_never_reacquires_on_a_target_that_just_released(clock, monkeypatch):
    # Reconcile asks the source while the target still holds the lease (WRONG_OWNER). Right
    # after that answer the target's restore fails and it releases the lease. The probe of the
    # target must not acquire it again; the source takes the tenant back instead.
    world = World(clock, restore_seconds=10_000, outcome="fail")
    out = _move_in(world, monkeypatch)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert world.acquires == [(0, "target")]

    clock.now = world.target_since + world.restore_seconds - 1

    def fail_restore_after_the_source_answers(url, body):
        if "10.0.0.1" in url and world.holder == "target":
            clock.sleep(1)  # the restore fails now, before the controller asks the target

    world.after_call = fail_restore_after_the_source_answers
    calls_before = len(world.calls)
    done = _reconcile_in(world, monkeypatch, out)

    assert done["outcome"] == move_tenant.ROLLED_BACK
    assert world.holder == "source"
    assert [w for _, w in world.acquires] == ["target", "source"]  # never the target again
    assert done["epoch"] == world.epoch == EPOCH + 2
    assert [w for _, w, _ in world.calls[calls_before:]] == ["source", "target", "source"]


def test_final_probe_never_reacquires_on_a_target_that_just_released(clock, monkeypatch):
    # The same race at the end of the rollback window: the source's last ask gets WRONG_OWNER,
    # then the target's restore fails and releases before the final probe.
    world = World(clock, restore_seconds=10_000, outcome="fail")

    def release_after_the_last_source_ask(url, body):
        if "10.0.0.1" in url and url.endswith("/adopt") and clock.now >= 170:
            world.restore_seconds = 0  # the restore fails at the next look

    world.after_call = release_after_the_last_source_ask
    out = _move_in(world, monkeypatch)
    assert out["outcome"] == move_tenant.ROLLED_BACK
    assert world.holder == "source"
    assert [w for _, w in world.acquires] == ["target", "source"]


def test_target_probes_after_the_first_adopt_are_check_only(worker):
    source = worker({DRAIN: RELEASED, ADOPT: WRONG})
    target = worker({ADOPT: lambda body: (
        (503, {"error": {"code": "RESTORE_IN_PROGRESS"}}) if body.get("check_only")
        else (500, {"error": {"code": "RESTORE_FAILED"}})
    )})
    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ADOPT_PENDING
    assert target.calls[0] == (ADOPT, {"from_epoch": EPOCH})
    assert target.calls[1:] == [(ADOPT, {"from_epoch": EPOCH, "check_only": True})]

    move_tenant.lambda_handler(out)
    assert target.calls[-1] == (ADOPT, {"from_epoch": EPOCH, "check_only": True})
    assert all(body == {"from_epoch": EPOCH} for _, body in source.calls[1:])


# ---- EPOCH_MISMATCH (adopt acquires only while the epoch is still from_epoch) ---------------


def _mismatch(epoch):
    return (409, {"error": {"code": "EPOCH_MISMATCH", "message": "no", "request_id": "r"},
                  "epoch": epoch})


def test_target_epoch_mismatch_rolls_back_to_the_source_at_the_current_epoch(worker):
    # The target acquired (e+1), failed its restore and released: the source's adopt-back at e
    # is refused, so it is sent once more at the epoch the source reported.
    def source_adopt(body):
        if body["from_epoch"] == EPOCH:
            return _mismatch(EPOCH + 1)
        return _adopted(body["from_epoch"] + 1)

    source = worker({DRAIN: RELEASED, ADOPT: source_adopt})
    target = worker({ADOPT: _mismatch(EPOCH + 1)})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.ROLLED_BACK
    assert out["epoch"] == EPOCH + 2
    assert [body for path, body in source.calls if path == ADOPT] == [
        {"from_epoch": EPOCH}, {"from_epoch": EPOCH + 1},
    ]


def test_source_refusing_every_epoch_is_epoch_changed(worker):
    source = worker({DRAIN: RELEASED, ADOPT: lambda body: _mismatch(body["from_epoch"] + 1)})
    target = worker({ADOPT: (500, {"error": {"code": "RESTORE_FAILED"}})})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.EPOCH_CHANGED
    assert len([p for p in source.paths() if p == ADOPT]) == 2  # one retry, never a loop


def test_epoch_mismatch_without_an_epoch_is_not_retried(worker):
    source = worker({DRAIN: RELEASED,
                     ADOPT: (409, {"error": {"code": "EPOCH_MISMATCH"}})})
    target = worker({ADOPT: (500, {})})

    out = _move(source.addr, target.addr)
    assert out["outcome"] == move_tenant.EPOCH_CHANGED
    assert len([p for p in source.paths() if p == ADOPT]) == 1
