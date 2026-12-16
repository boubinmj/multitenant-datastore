"""Tenant router (CL-08): sends each tenant's statements to the worker task that owns it.

Runs behind the internal ALB that the edge API reaches over its VPC link. Same image as the
worker, started as `uvicorn app.router:app`. Per request:

1. Read the tenant's placement item (strongly consistent): owner, epoch, lease_until and
   owner_addr, which the worker wrote when it took the lease.
2. Forward the body unchanged to http://{owner_addr}/tenants/{tenant_id}/execute.
3. If the worker answers 409 WRONG_OWNER, can't be connected to, or nobody holds a valid
   lease, ownership is moving: wait briefly, read placement again and retry. Clients never
   see WRONG_OWNER. When the retries run out they get 503 TENANT_UNAVAILABLE + Retry-After.

Only what is safe to repeat is retried. The worker returns WRONG_OWNER before running
anything, and a refused connection means nothing was sent. A timeout or a connection that
drops mid-request may already have run the statement, so those return 504 / 502 and are
never retried: retrying could run an INSERT twice.

Stateless: holds no leases and opens no databases, so it can be restarted or scaled freely.
Every response, the workers' included, uses the edge error format (errors.py), because the
edge passes responses to clients unchanged.
"""

import functools
import http.client
import json
import logging
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import Depends, FastAPI, Request, Response
from starlette.concurrency import run_in_threadpool

from app import metrics, tracing
from app.errors import REQUEST_ID_HEADER, api_error, install_error_handlers, request_id
from app.main import TENANT_ID
from app.placement import PlacementClient, get_placement_client

log = logging.getLogger("router")

TENANT_HEADER = "X-Tenant-Id"

# 1 try + 3 retries; the waits add up to under a second, far inside the edge's 29 s.
MAX_ATTEMPTS = 4
BACKOFF_SECONDS = (0.1, 0.25, 0.5)
CONNECT_TIMEOUT_SECONDS = 1.0
# Under API Gateway's 29 s integration timeout, so the client gets our 504, not the edge's.
READ_TIMEOUT_SECONDS = 25.0
RETRY_AFTER_SECONDS = 1

# Replaced in tests so retries don't sleep.
_sleep = time.sleep


# ---- forwarding to a worker ----------------------------------------------------------


class NotDelivered(Exception):
    """Couldn't connect, so the worker never saw the request. Safe to retry."""


class DeliveryUnknown(Exception):
    """Failed after the request was sent: the worker may have run it. Never retried."""

    def __init__(self, message: str, *, timed_out: bool) -> None:
        super().__init__(message)
        self.timed_out = timed_out


@dataclass(frozen=True)
class Upstream:
    status: int
    body: bytes
    content_type: str


class HttpForwarder:
    """POSTs to a worker, sorting failures into NotDelivered / DeliveryUnknown."""

    def __init__(
        self,
        connect_timeout: float = CONNECT_TIMEOUT_SECONDS,
        read_timeout: float = READ_TIMEOUT_SECONDS,
    ) -> None:
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout

    def post(self, addr: str, path: str, body: bytes, headers: dict[str, str]) -> Upstream:
        host, _, port = addr.rpartition(":")
        conn = http.client.HTTPConnection(host, int(port), timeout=self.connect_timeout)
        try:
            try:
                conn.connect()
            except OSError as exc:
                raise NotDelivered(f"{addr}: {exc}") from exc
            conn.sock.settimeout(self.read_timeout)
            try:
                conn.request("POST", path, body=body, headers=headers)
                resp = conn.getresponse()
                content_type = resp.getheader("Content-Type") or "application/json"
                return Upstream(resp.status, resp.read(), content_type)
            except TimeoutError as exc:  # before OSError: it's a subclass
                raise DeliveryUnknown(f"{addr}: timed out", timed_out=True) from exc
            except (OSError, http.client.HTTPException) as exc:
                raise DeliveryUnknown(f"{addr}: {exc!r}", timed_out=False) from exc
        finally:
            conn.close()


@functools.cache
def get_forwarder() -> HttpForwarder:
    return HttpForwarder()


def _error_code(body: bytes) -> str | None:
    try:
        return json.loads(body)["error"]["code"]
    except (ValueError, KeyError, TypeError):
        return None


# ---- routing -----------------------------------------------------------------------


def route(
    tenant_id: str,
    body: bytes,
    rid: str,
    placement: PlacementClient,
    forwarder: HttpForwarder,
    trace_header: str | None = None,
) -> Response:
    with tracing.segment(
        "tenant-router", trace_header, url=f"/tenants/{tenant_id}/execute", tenant_id=tenant_id
    ):
        return _route(tenant_id, body, rid, placement, forwarder)


def _route(
    tenant_id: str,
    body: bytes,
    rid: str,
    placement: PlacementClient,
    forwarder: HttpForwarder,
) -> Response:
    path = f"/tenants/{tenant_id}/execute"
    headers = {"Content-Type": "application/json", REQUEST_ID_HEADER: rid}

    for attempt in range(MAX_ATTEMPTS):
        if attempt:
            _sleep(BACKOFF_SECONDS[min(attempt, len(BACKOFF_SECONDS)) - 1])

        try:
            lease = placement.get(tenant_id)
        except Exception:
            log.exception("placement lookup failed for %s", tenant_id)
            raise api_error(
                503, "PLACEMENT_UNAVAILABLE", "cannot look up the tenant's owner"
            ) from None

        if lease is None or not lease.owner_addr or lease.lease_until_ms < placement.now_ms():
            # Nobody is serving the tenant right now; a takeover may be under way.
            log.info("no routable owner for %s (attempt %d)", tenant_id, attempt + 1)
            continue

        try:
            with tracing.subsegment("tenant-worker", namespace="remote"):
                trace = tracing.downstream_header()
                upstream = forwarder.post(
                    lease.owner_addr, path, body,
                    {**headers, tracing.TRACE_HEADER: trace} if trace else headers,
                )
        except NotDelivered as exc:
            log.warning("worker unreachable for %s: %s", tenant_id, exc)
            continue
        except DeliveryUnknown as exc:
            log.error("request %s to %s failed after sending: %s", rid, tenant_id, exc)
            if exc.timed_out:
                raise api_error(
                    504, "WORKER_TIMEOUT",
                    "the worker did not answer in time; the statement may or may not have run",
                ) from None
            raise api_error(
                502, "WORKER_ERROR",
                "the connection to the worker failed; the statement may or may not have run",
            ) from None

        if upstream.status == 409 and _error_code(upstream.body) == "WRONG_OWNER":
            log.info("%s says WRONG_OWNER for %s; re-reading placement", lease.owner_addr, tenant_id)
            continue

        return Response(upstream.body, upstream.status, media_type=upstream.content_type)

    raise api_error(
        503, "TENANT_UNAVAILABLE",
        "the tenant's database is moving or not being served; retry shortly",
        headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
    )


# ---- app ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(_app: FastAPI):
    get_placement_client()  # fail at startup if the placement table isn't configured
    tracing.init("tenant-router")
    yield


app = FastAPI(title="tenant-router", lifespan=lifespan)
install_error_handlers(app)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/tenants/{tenant_id}/execute")
async def execute(
    tenant_id: str,
    request: Request,
    placement: PlacementClient = Depends(get_placement_client),
    forwarder: HttpForwarder = Depends(get_forwarder),
) -> Response:
    if not TENANT_ID.fullmatch(tenant_id):
        raise api_error(400, "INVALID_TENANT_ID", "tenant id must match [A-Za-z0-9_-]{1,64}")
    # The edge sends the tenant both ways, both taken from the token. A mismatch means
    # something between the edge and here rewrote the request.
    header_tenant = request.headers.get(TENANT_HEADER)
    if header_tenant is not None and header_tenant != tenant_id:
        raise api_error(400, "TENANT_MISMATCH", f"{TENANT_HEADER} does not match the path")

    body = await request.body()
    started = time.monotonic()
    status = 500
    try:
        # Blocking DynamoDB and HTTP calls: keep them off the event loop.
        response = await run_in_threadpool(
            route, tenant_id, body, request_id(request), placement, forwarder,
            request.headers.get(tracing.TRACE_HEADER),
        )
        status = response.status_code
        return response
    except Exception as exc:
        status = getattr(exc, "status_code", 500)
        raise
    finally:
        # Only for a valid tenant ID: dimensions must never come from arbitrary input.
        metrics.emit("mtdb/router", {"TenantId": tenant_id},
                     metrics.request_values(status, started), status=status)
