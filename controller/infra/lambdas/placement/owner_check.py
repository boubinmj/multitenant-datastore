"""CP-13: count the tenants that should have an owner and have none, as a CloudWatch metric.

Runs every minute on an EventBridge schedule (always on: it only reads). OUTSIDE the VPC
(DynamoDB only). Writes nothing to the tables.

A tenant is **unowned** when its status says its data lives on a worker task (ACTIVE or
SUSPENDED, the same statuses failover re-places, plan_failover.NEEDS_OWNER) and its placement
item is missing, was never acquired, was released, or has a lease that has run out. Such a
tenant answers `503 TENANT_UNAVAILABLE` at the router until a worker adopts it.

A move (CP-07) or a failover (CP-08) leaves a tenant unowned for a few seconds up to a couple
of minutes, so one datapoint above zero is normal. The alarm (control_plane/observability.py)
only fires when the count stays above zero for several minutes in a row. While failover is
switched off, a dead worker task's tenants stay unowned until someone moves them: this alarm is
how you find out.

The count goes out as one Embedded Metric Format line on stdout (namespace
`mtdb/control-plane`, metric `UnownedTenants`, no dimensions), so the Lambda needs no
`cloudwatch:PutMetricData` permission. The same line lists the tenant ids (`unowned`), so
Logs Insights shows which tenants they were.

Input: ignored (the scheduled event).
Output: {"checked": n, "unowned": [...tenant ids...], "count": n}

Environment:
    PLACEMENT_TABLE_NAME, TENANTS_TABLE_NAME
"""

from __future__ import annotations

import json
import logging
import os
import time
from typing import Any

from . import fleet
from .plan_failover import NEEDS_OWNER

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Copied from control_plane/tenants_table.py (STATUS_INDEX_NAME); the tests check they match.
STATUS_INDEX_NAME = "ByStatus"
NAMESPACE = "mtdb/control-plane"
METRIC_NAME = "UnownedTenants"
# At most this many ids go into the log line (the count is always exact).
MAX_IDS_LOGGED = 100


def _write(line: str) -> None:  # replaced in tests
    print(line, flush=True)


def tenants_needing_owner(table: str) -> list[str]:
    """Ids of every ACTIVE or SUSPENDED tenant (ByStatus index, eventually consistent)."""
    dynamodb = fleet.clients().dynamodb
    out: set[str] = set()
    for status in NEEDS_OWNER:
        kwargs: dict = {
            "TableName": table,
            "IndexName": STATUS_INDEX_NAME,
            "KeyConditionExpression": "#s = :s",
            "ProjectionExpression": "#t",
            "ExpressionAttributeNames": {"#s": fleet.STATUS, "#t": fleet.TENANT_KEY},
            "ExpressionAttributeValues": {":s": {"S": status}},
        }
        while True:
            page = dynamodb.query(**kwargs)
            out.update(item[fleet.TENANT_KEY]["S"] for item in page.get("Items", []))
            if "LastEvaluatedKey" not in page:
                break
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    return sorted(out)


def unowned_tenants(tenant_ids: list[str], placements: list[fleet.Placement], now: int) -> list[str]:
    by_id = {p.tenant_id: p for p in placements}
    return [t for t in tenant_ids if (p := by_id.get(t)) is None or p.is_free(now)]


def emit(count: int, unowned: list[str], checked: int) -> None:
    """One EMF line: CloudWatch turns it into the UnownedTenants metric."""
    record = {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [
                {
                    "Namespace": NAMESPACE,
                    "Dimensions": [[]],
                    "Metrics": [{"Name": METRIC_NAME, "Unit": "Count"}],
                }
            ],
        },
        METRIC_NAME: count,
        "checked": checked,
        "unowned": unowned[:MAX_IDS_LOGGED],
    }
    _write(json.dumps(record))


def lambda_handler(_event: dict | None = None, _context: Any = None) -> dict:
    now = fleet.now_ms()
    needing = tenants_needing_owner(os.environ["TENANTS_TABLE_NAME"])
    placements = fleet.placements(os.environ["PLACEMENT_TABLE_NAME"]) if needing else []
    unowned = unowned_tenants(needing, placements, now)

    emit(len(unowned), unowned, len(needing))
    result = {"checked": len(needing), "unowned": unowned, "count": len(unowned)}
    (logger.warning if unowned else logger.info)(json.dumps(result))
    return result
