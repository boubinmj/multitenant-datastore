"""Tenant router tests. Workers are faked per address; one test routes to the real worker app.

Fixtures (client, placement, clock, ddb) are in conftest.py.
"""

import json
import socket

import pytest
from fastapi.testclient import TestClient

from app import main, router
from app.placement import get_placement_client
from app.router import DeliveryUnknown, HttpForwarder, NotDelivered, Upstream, get_forwarder

LEASE_SECONDS = main.LEASE_SECONDS
LEASE_MS = LEASE_SECONDS * 1000
ADDR_A = "10.0.0.5:8080"
ADDR_B = "10.0.0.6:8080"


def reply(status: int, payload: dict) -> Upstream:
    return Upstream(status, json.dumps(payload).encode(), "application/json")


WRONG_OWNER = reply(409, {"error": {"code": "WRONG_OWNER", "message": "no", "request_id": "x"}})
OK = reply(200, {"columns": ["x"], "rows": [[1]], "rowcount": -1})


class FakeWorkers:
    """Stands in for HttpForwarder. An address with no handler refuses connections."""

    def __init__(self) -> None:
        self.handlers = {}
        self.calls = []

    def post(self, addr, path, body, headers):
        self.calls.append((addr, path, body, headers))
        handler = self.handlers.get(addr)
        if handler is None:
            raise NotDelivered(f"{addr}: connection refused")
        return handler(path, body, headers)

    @property
    def addrs(self):
        return [call[0] for call in self.calls]


@pytest.fixture
def workers():
    return FakeWorkers()


@pytest.fixture
def route_client(placement, workers, monkeypatch):
    monkeypatch.setattr(router, "_sleep", lambda _seconds: None)
    router.app.dependency_overrides[get_placement_client] = lambda: placement
    router.app.dependency_overrides[get_forwarder] = lambda: workers
    # Not a context manager, so the lifespan (env-based placement client) doesn't run.
    yield TestClient(router.app)
    router.app.dependency_overrides.clear()


def send(route_client, tenant="acme", sql="SELECT 1", headers=None):
    return route_client.post(
        f"/tenants/{tenant}/execute", json={"sql": sql, "params": []}, headers=headers or {}
    )


def error(resp) -> dict:
    return resp.json()["error"]


# ---- routing ------------------------------------------------------------------------


def test_routes_to_the_real_worker_that_owns_the_tenant(
    route_client, client, provision, workers, monkeypatch
):
    monkeypatch.setattr(main, "WORKER_ADDR", ADDR_A)
    provision("acme")  # worker takes the lease and records ADDR_A; tenant ends ACTIVE

    def via_worker(path, body, headers):
        resp = client.post(path, content=body, headers=headers)
        return Upstream(resp.status_code, resp.content, resp.headers["content-type"])

    workers.handlers[ADDR_A] = via_worker
    assert send(route_client, sql="CREATE TABLE t (x INTEGER)").status_code == 200
    assert send(route_client, sql="INSERT INTO t VALUES (7)").status_code == 200
    assert send(route_client, sql="SELECT x FROM t").json()["rows"] == [[7]]


def test_forwards_body_and_request_id(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)
    workers.handlers[ADDR_A] = lambda *_: OK
    send(route_client, sql="SELECT 42", headers={"X-Request-Id": "req-7"})

    _addr, path, body, headers = workers.calls[0]
    assert path == "/tenants/acme/execute"
    assert json.loads(body) == {"sql": "SELECT 42", "params": []}
    assert headers["X-Request-Id"] == "req-7"


def test_worker_errors_pass_through_unchanged(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)
    sql_error = reply(400, {"error": {"code": "SQL_ERROR", "message": "boom", "request_id": "r"}})
    workers.handlers[ADDR_A] = lambda *_: sql_error

    resp = send(route_client)
    assert resp.status_code == 400
    assert resp.content == sql_error.body
    assert workers.addrs == [ADDR_A]  # not a routing problem: no retry


# ---- WRONG_OWNER and retries ------------------------------------------------------------


def test_wrong_owner_is_retried_against_the_new_owner(route_client, placement, workers, clock):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)

    def moved_away(*_):
        # Task A lost the tenant to task B just before this request reached it.
        clock.advance(LEASE_MS + 1)
        placement.acquire("acme", "task-b", LEASE_SECONDS, owner_addr=ADDR_B)
        return WRONG_OWNER

    workers.handlers[ADDR_A] = moved_away
    workers.handlers[ADDR_B] = lambda *_: OK

    resp = send(route_client)
    assert resp.status_code == 200
    assert workers.addrs == [ADDR_A, ADDR_B]


def test_wrong_owner_never_reaches_the_client(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)
    workers.handlers[ADDR_A] = lambda *_: WRONG_OWNER

    resp = send(route_client, headers={"X-Request-Id": "req-9"})
    assert resp.status_code == 503
    assert error(resp)["code"] == "TENANT_UNAVAILABLE"
    assert error(resp)["request_id"] == "req-9"
    assert resp.headers["Retry-After"] == "1"
    assert workers.addrs == [ADDR_A] * router.MAX_ATTEMPTS


def test_unowned_tenant_is_503_without_calling_a_worker(route_client, workers):
    resp = send(route_client, tenant="nobody")
    assert resp.status_code == 503
    assert error(resp)["code"] == "TENANT_UNAVAILABLE"
    assert workers.calls == []


def test_expired_lease_is_not_routed(route_client, placement, workers, clock):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)
    workers.handlers[ADDR_A] = lambda *_: OK
    clock.advance(LEASE_MS + 1)  # task A died without releasing

    assert error(send(route_client))["code"] == "TENANT_UNAVAILABLE"
    assert workers.calls == []


def test_owner_without_address_is_not_routed(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS)  # e.g. a worker run outside ECS
    assert error(send(route_client))["code"] == "TENANT_UNAVAILABLE"
    assert workers.calls == []


def test_refused_connection_is_retried(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)
    attempts = []

    def refuse_once(*_):
        attempts.append(1)
        if len(attempts) == 1:
            raise NotDelivered("refused")
        return OK

    workers.handlers[ADDR_A] = refuse_once
    assert send(route_client).status_code == 200
    assert len(attempts) == 2


def test_timeout_is_not_retried(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)

    def hang(*_):
        raise DeliveryUnknown("timed out", timed_out=True)

    workers.handlers[ADDR_A] = hang
    resp = send(route_client, sql="INSERT INTO t VALUES (1)")
    assert resp.status_code == 504
    assert error(resp)["code"] == "WORKER_TIMEOUT"
    assert workers.addrs == [ADDR_A]  # the INSERT may have run: never send it twice


def test_dropped_connection_is_not_retried(route_client, placement, workers):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr=ADDR_A)

    def drop(*_):
        raise DeliveryUnknown("reset", timed_out=False)

    workers.handlers[ADDR_A] = drop
    resp = send(route_client)
    assert resp.status_code == 502
    assert error(resp)["code"] == "WORKER_ERROR"
    assert workers.addrs == [ADDR_A]


def test_placement_unreachable_is_503(route_client, placement, monkeypatch):
    def unreachable(_tenant_id):
        raise ConnectionError("dynamodb down")

    monkeypatch.setattr(placement, "get", unreachable)
    resp = send(route_client)
    assert resp.status_code == 503
    assert error(resp)["code"] == "PLACEMENT_UNAVAILABLE"


# ---- request checks -----------------------------------------------------------------


def test_invalid_tenant_id(route_client, workers):
    resp = send(route_client, tenant="bad.id")
    assert resp.status_code == 400
    assert error(resp)["code"] == "INVALID_TENANT_ID"
    assert workers.calls == []


def test_tenant_header_must_match_path(route_client, workers):
    resp = send(route_client, headers={"X-Tenant-Id": "someone-else"})
    assert resp.status_code == 400
    assert error(resp)["code"] == "TENANT_MISMATCH"
    assert workers.calls == []


def test_health(route_client):
    assert route_client.get("/health").json() == {"status": "ok"}


# ---- HttpForwarder against real sockets --------------------------------------------------


def test_forwarder_refused_connection_is_not_delivered():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    # Socket closed: nothing listens on the port any more.
    with pytest.raises(NotDelivered):
        HttpForwarder(connect_timeout=1).post(f"127.0.0.1:{port}", "/x", b"{}", {})


def test_forwarder_silent_worker_times_out_as_delivery_unknown():
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen()  # the kernel completes the connect, but nobody ever answers
        port = server.getsockname()[1]
        with pytest.raises(DeliveryUnknown) as exc:
            HttpForwarder(connect_timeout=1, read_timeout=0.2).post(
                f"127.0.0.1:{port}", "/x", b"{}", {}
            )
    assert exc.value.timed_out
