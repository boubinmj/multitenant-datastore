"""CloudWatch metrics as Embedded Metric Format (EMF) log lines (CL-14).

Each emit() prints one JSON line to stdout. ECS ships stdout to CloudWatch Logs, and CloudWatch
turns EMF lines into metrics, so the VPC needs no CloudWatch monitoring endpoint. The same
lines can be searched in Logs Insights.

Namespaces: mtdb/worker and mtdb/router, dimension TenantId. Set METRICS_ENABLED=0 to stop.
"""

import json
import os
import sys
import threading
import time

ENABLED = os.environ.get("METRICS_ENABLED", "1") == "1"
_lock = threading.Lock()


def _write(line: str) -> None:  # replaced in tests
    with _lock:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()


def emit(
    namespace: str,
    dimensions: dict[str, str],
    values: dict[str, tuple[float, str]],
    **properties,
) -> None:
    """values: metric name -> (value, unit), e.g. {"LatencyMs": (12.5, "Milliseconds")}."""
    if not ENABLED or not values:
        return
    record = {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": namespace,
                    "Dimensions": [list(dimensions)],
                    "Metrics": [{"Name": n, "Unit": unit} for n, (_, unit) in values.items()],
                }
            ],
        },
        **dimensions,
        **{name: value for name, (value, _) in values.items()},
        **properties,
    }
    _write(json.dumps(record, default=str))


def request_values(status: int, started: float) -> dict[str, tuple[float, str]]:
    """Latency, request count and error counts for one request."""
    return {
        "LatencyMs": (round((time.monotonic() - started) * 1000, 2), "Milliseconds"),
        "Requests": (1, "Count"),
        "Errors": (1 if status >= 500 else 0, "Count"),
        "ClientErrors": (1 if 400 <= status < 500 else 0, "Count"),
    }
