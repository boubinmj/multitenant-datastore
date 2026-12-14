"""AWS X-Ray tracing for the router and the worker (CL-14).

On only when XRAY_ENABLED=1 (CDK sets it); otherwise every function here is a no-op, so tests
and docker compose need neither the SDK nor a daemon. When on:

- Each request is one segment ("tenant-router" / "tenant-worker"), annotated with tenant_id.
  The router continues the ALB's X-Amzn-Trace-Id; the worker continues the router's.
- The router's call to a worker is a remote subsegment, and it passes the trace header on, so
  X-Ray links router and worker in one trace and draws them on the service map.
- botocore is patched, so DynamoDB and S3 calls show up as subsegments.
- Every request is recorded (no sampling): this is a demo-sized service.

Segments go over UDP to the X-Ray daemon sidecar on 127.0.0.1:2000 (same task), which sends
them to X-Ray through the VPC endpoint.
"""

import contextlib
import os
from collections.abc import Iterator
from typing import Any

TRACE_HEADER = "X-Amzn-Trace-Id"
ENABLED = os.environ.get("XRAY_ENABLED") == "1"
_recorder: Any = None


def init(service: str) -> None:
    """Call once at startup."""
    global _recorder
    if not ENABLED or _recorder is not None:
        return
    from aws_xray_sdk.core import patch, xray_recorder

    # IGNORE_ERROR: boto3 calls outside a request (the lease heartbeat) have no segment.
    xray_recorder.configure(service=service, context_missing="IGNORE_ERROR", sampling=False)
    patch(("botocore",))
    _recorder = xray_recorder


@contextlib.contextmanager
def segment(name: str, trace_header: str | None, *, url: str, tenant_id: str) -> Iterator[Any]:
    """A request's segment. Records the HTTP status from a raised HTTPException, else 200."""
    if _recorder is None:
        yield None
        return
    from aws_xray_sdk.core.models import http
    from aws_xray_sdk.core.models.trace_header import TraceHeader

    header = TraceHeader.from_header_str(trace_header) if trace_header else None
    seg = _recorder.begin_segment(
        name,
        traceid=header.root if header else None,
        parent_id=header.parent if header else None,
        sampling=1,
    )
    seg.put_http_meta(http.METHOD, "POST")
    seg.put_http_meta(http.URL, url)
    seg.put_annotation("tenant_id", tenant_id)
    status = 200
    try:
        yield seg
    except Exception as exc:
        status = getattr(exc, "status_code", 500)
        if status >= 500:
            seg.add_exception(exc, [])
        raise
    finally:
        seg.put_http_meta(http.STATUS, status)
        seg.apply_status_code(status)
        _recorder.end_segment()


@contextlib.contextmanager
def subsegment(name: str, namespace: str = "local") -> Iterator[Any]:
    if _recorder is None:
        yield None
        return
    sub = _recorder.begin_subsegment(name, namespace)
    try:
        yield sub
    except Exception as exc:
        if sub is not None:
            sub.add_exception(exc, [])
        raise
    finally:
        _recorder.end_subsegment()


def downstream_header() -> str | None:
    """X-Amzn-Trace-Id for an outgoing call, parented on the current (sub)segment."""
    if _recorder is None:
        return None
    from aws_xray_sdk.core.models.trace_header import TraceHeader

    entity = _recorder.current_subsegment() or _recorder.current_segment()
    if entity is None:
        return None
    return TraceHeader(root=entity.trace_id, parent=entity.id, sampled=1).to_header_str()
