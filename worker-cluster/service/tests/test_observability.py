"""CL-14: per-tenant metrics (EMF lines) and X-Ray tracing.

Fixtures (client, provision, placement, clock) are in conftest.py.
"""

import datetime
import json
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import main, metrics, router, tracing
from app.placement import Lease, get_placement_client
from app.replication import ReplicationConfig, Replicator
from app.router import NotDelivered, Upstream, get_forwarder

ADDR_A = "10.0.0.5:8080"
OK = Upstream(200, b'{"columns": ["x"], "rows": [[1]], "rowcount": -1}', "application/json")


class FakeWorkers:
    """Stands in for HttpForwarder (same as in test_router.py)."""

    def __init__(self) -> None:
        self.handlers = {}
        self.calls = []

    def post(self, addr, path, body, headers):
        self.calls.append((addr, path, body, headers))
        handler = self.handlers.get(addr)
        if handler is None:
            raise NotDelivered(f"{addr}: connection refused")
        return handler(path, body, headers)


@pytest.fixture
def workers():
    return FakeWorkers()


@pytest.fixture
def route_client(placement, workers, monkeypatch):
    monkeypatch.setattr(router, "_sleep", lambda _seconds: None)
    router.app.dependency_overrides[get_placement_client] = lambda: placement
    router.app.dependency_overrides[get_forwarder] = lambda: workers
    yield TestClient(router.app)
    router.app.dependency_overrides.clear()


def send(route_client, tenant="acme", headers=None):
    return route_client.post(
        f"/tenants/{tenant}/execute", json={"sql": "SELECT 1", "params": []},
        headers=headers or {},
    )


@pytest.fixture
def emitted(monkeypatch):
    """Every EMF record printed during the test, parsed."""
    lines: list[dict] = []
    monkeypatch.setattr(metrics, "ENABLED", True)
    monkeypatch.setattr(metrics, "_write", lambda line: lines.append(json.loads(line)))
    return lines


def records(emitted, namespace):
    return [r for r in emitted if r["_aws"]["CloudWatchMetrics"][0]["Namespace"] == namespace]


def metric_names(record) -> set[str]:
    return {m["Name"] for m in record["_aws"]["CloudWatchMetrics"][0]["Metrics"]}


# ---- EMF format ----------------------------------------------------------------------


def test_emf_record_shape(emitted):
    metrics.emit("mtdb/worker", {"TenantId": "acme"}, {"LatencyMs": (3.5, "Milliseconds")},
                 epoch=4)
    (record,) = emitted
    directive = record["_aws"]["CloudWatchMetrics"][0]
    assert directive == {
        "Namespace": "mtdb/worker",
        "Dimensions": [["TenantId"]],
        "Metrics": [{"Name": "LatencyMs", "Unit": "Milliseconds"}],
    }
    assert record["TenantId"] == "acme" and record["LatencyMs"] == 3.5 and record["epoch"] == 4


def test_disabled_metrics_print_nothing(emitted, monkeypatch):
    monkeypatch.setattr(metrics, "ENABLED", False)
    metrics.emit("mtdb/worker", {"TenantId": "acme"}, {"Requests": (1, "Count")})
    assert emitted == []


@pytest.mark.parametrize(
    "status,errors,client_errors", [(200, 0, 0), (404, 0, 1), (503, 1, 0)]
)
def test_request_values_classify_status(status, errors, client_errors):
    values = metrics.request_values(status, time.monotonic())
    assert values["Requests"] == (1, "Count")
    assert values["Errors"][0] == errors and values["ClientErrors"][0] == client_errors
    assert values["LatencyMs"][1] == "Milliseconds" and values["LatencyMs"][0] >= 0


# ---- worker request metrics ----------------------------------------------------------


def test_worker_emits_latency_and_errors_per_tenant(client, provision, emitted):
    provision("acme")
    client.post("/tenants/acme/execute", json={"sql": "CREATE TABLE t (x)"})
    client.post("/tenants/acme/execute", json={"sql": "SELEC nonsense"})

    ok, bad = records(emitted, "mtdb/worker")
    assert ok["TenantId"] == "acme" and ok["status"] == 200 and ok["Errors"] == 0
    assert bad["status"] == 400 and bad["ClientErrors"] == 1
    assert {"LatencyMs", "Requests", "Errors", "ClientErrors"} <= metric_names(ok)


def test_wrong_owner_counts_as_a_client_error(client, emitted):
    client.post("/tenants/nobody/execute", json={"sql": "SELECT 1"})
    (record,) = records(emitted, "mtdb/worker")
    assert record["status"] == 409 and record["ClientErrors"] == 1


def test_invalid_tenant_id_is_never_a_dimension(client, emitted):
    client.post("/tenants/bad.id/execute", json={"sql": "SELECT 1"})
    assert records(emitted, "mtdb/worker") == []


# ---- worker per-tenant gauges (heartbeat) --------------------------------------------


@pytest.fixture
def fresh_metrics_state(monkeypatch):
    monkeypatch.setattr(main, "_acquired_at", {})
    monkeypatch.setattr(main, "_last_write", {})


def test_heartbeat_emits_lease_and_size_per_tenant(
    client, provision, placement, clock, emitted, fresh_metrics_state
):
    provision("acme")
    client.post("/tenants/acme/execute", json={"sql": "CREATE TABLE t (x)"})
    clock.advance(5_000)
    emitted.clear()

    main.emit_tenant_metrics(placement)

    (record,) = records(emitted, "mtdb/worker")
    assert record["TenantId"] == "acme"
    assert metric_names(record) == {"LeaseAgeSeconds", "LeaseRemainingSeconds", "DatabaseBytes"}
    assert record["LeaseRemainingSeconds"] == pytest.approx(main.LEASE_SECONDS - 5, abs=0.1)
    assert record["LeaseAgeSeconds"] >= 0
    assert record["DatabaseBytes"] > 0
    assert record["epoch"] >= 1 and record["task_id"] == main.TASK_ID


def test_heartbeat_includes_replication_lag_when_replicating(
    client, provision, placement, emitted, fresh_metrics_state, monkeypatch
):
    provision("acme")
    client.post("/tenants/acme/execute", json={"sql": "CREATE TABLE t (x)"})

    class LagOf:
        def replication_lag(self, lease, last_write, now):
            assert last_write is not None  # the CREATE TABLE above was recorded as a write
            return 2.04

    monkeypatch.setattr(main, "_replicator", LagOf())
    emitted.clear()
    main.emit_tenant_metrics(placement)

    (record,) = records(emitted, "mtdb/worker")
    assert record["ReplicationLagSeconds"] == 2.0  # rounded to 0.1 s


def test_reads_do_not_count_as_writes(client, provision, fresh_metrics_state):
    provision("acme")
    client.post("/tenants/acme/execute", json={"sql": "SELECT 1"})
    assert "acme" not in main._last_write


# ---- replication lag -----------------------------------------------------------------


class ObjectsAt:
    """Minimal S3 stand-in for generation_span: one listing page of LastModified times."""

    def __init__(self, *uploaded_at: float) -> None:
        self.uploaded_at = uploaded_at

    def get_paginator(self, _name):
        return self

    def paginate(self, **_kwargs):
        contents = [
            {
                "Key": f"k{i}",
                "LastModified": datetime.datetime.fromtimestamp(t, datetime.timezone.utc),
            }
            for i, t in enumerate(self.uploaded_at)
        ]
        return [{"Contents": contents}] if contents else [{}]


def lag(s3, last_write, now):
    config = ReplicationConfig(
        bucket="b", region="us-east-2", config_dir=Path("unused"), data_dir=Path("unused")
    )
    replicator = Replicator(config, kms_key_for=lambda _t: None, s3_client=s3)
    lease = Lease(tenant_id="acme", owner_task="t", epoch=3, lease_until_ms=0, owner_addr=None)
    return replicator.replication_lag(lease, last_write, now)


def test_no_writes_means_no_lag():
    assert lag(ObjectsAt(), None, 1000.0) == 0.0


def test_write_not_yet_uploaded_counts_from_the_write():
    assert lag(ObjectsAt(), 990.0, 1000.0) == 10.0
    assert lag(ObjectsAt(980.0), 990.0, 1000.0) == 10.0


def test_upload_after_the_write_means_caught_up():
    assert lag(ObjectsAt(980.0, 991.0), 990.0, 1000.0) == 0.0


# ---- router metrics ------------------------------------------------------------------


@pytest.fixture
def owned_by_a(placement):
    placement.acquire("acme", "task-a", main.LEASE_SECONDS, owner_addr=ADDR_A)


def test_router_emits_per_tenant_request_metrics(route_client, workers, owned_by_a, emitted):
    workers.handlers[ADDR_A] = lambda *_: OK
    assert send(route_client).status_code == 200

    (record,) = records(emitted, "mtdb/router")
    assert record["TenantId"] == "acme" and record["status"] == 200
    assert {"LatencyMs", "Requests", "Errors", "ClientErrors"} <= metric_names(record)


def test_router_counts_unavailable_tenant_as_error(route_client, emitted):
    assert send(route_client, tenant="ghost").status_code == 503
    (record,) = records(emitted, "mtdb/router")
    assert record["TenantId"] == "ghost" and record["Errors"] == 1


# ---- tracing -------------------------------------------------------------------------


def test_tracing_is_a_no_op_when_disabled(route_client, workers, owned_by_a):
    assert tracing._recorder is None
    workers.handlers[ADDR_A] = lambda *_: OK
    send(route_client)
    (_, _, _, headers) = workers.calls[0]
    assert tracing.TRACE_HEADER not in headers


class CollectingEmitter:
    """Takes the place of the UDP emitter: keeps finished segments instead of sending them."""

    def __init__(self) -> None:
        self.entities = []

    def send_entity(self, entity) -> None:
        self.entities.append(json.loads(entity.serialize()))

    def set_daemon_address(self, _address) -> None:
        pass

    @property
    def ip(self):
        return "127.0.0.1"

    @property
    def port(self):
        return 2000


@pytest.fixture
def xray(monkeypatch):
    from aws_xray_sdk.core import AWSXRayRecorder

    emitter = CollectingEmitter()
    recorder = AWSXRayRecorder()
    recorder.configure(
        service="test", sampling=False, context_missing="IGNORE_ERROR", emitter=emitter
    )
    monkeypatch.setattr(tracing, "_recorder", recorder)
    return emitter


def test_router_trace_continues_into_the_worker(
    route_client, client, provision, workers, xray, monkeypatch
):
    monkeypatch.setattr(main, "WORKER_ADDR", ADDR_A)
    provision("acme")

    def via_worker(path, body, headers):
        resp = client.post(path, content=body, headers=headers)
        return Upstream(resp.status_code, resp.content, resp.headers["content-type"])

    workers.handlers[ADDR_A] = via_worker
    root = "1-5f84c7a1-0123456789abcdef01234567"
    resp = send(route_client, headers={tracing.TRACE_HEADER: f"Root={root};Sampled=1"})
    assert resp.status_code == 200

    by_name = {e["name"]: e for e in xray.entities}
    worker, edge = by_name["tenant-worker"], by_name["tenant-router"]
    # Both segments belong to the caller's trace...
    assert worker["trace_id"] == edge["trace_id"] == root
    # ...and the worker's parent is the router's "tenant-worker" remote subsegment.
    (call,) = edge["subsegments"]
    assert call["namespace"] == "remote" and worker["parent_id"] == call["id"]
    assert worker["annotations"]["tenant_id"] == "acme"
    assert worker["http"]["response"]["status"] == 200


def test_error_status_is_recorded_on_the_segment(route_client, xray):
    send(route_client, tenant="ghost")
    (segment,) = [e for e in xray.entities if e["name"] == "tenant-router"]
    assert segment["http"]["response"]["status"] == 503
    assert segment.get("fault") is True
