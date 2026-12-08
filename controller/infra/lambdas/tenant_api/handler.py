"""CP-04: the tenant API Lambda behind the edge admin routes (ID-04, Lambda proxy integration).

Contract: docs/interfaces/tenant-api.md. Errors use the edge shape (docs/interfaces/errors.md):
    {"error": {"code": "...", "message": "...", "request_id": "..."}}

Routes (the authorizer has already checked the caller is an admin):
    GET    /v1/admin/tenants                      200 {"tenants": [...]}
    POST   /v1/admin/tenants                      202 PROVISIONING, starts provision workflow
    GET    /v1/admin/tenants/{tenant_id}          200 {"tenant": ...}
    DELETE /v1/admin/tenants/{tenant_id}          202 DELETING, starts delete workflow
    POST   /v1/admin/tenants/{tenant_id}/suspend  200 SUSPENDED
    POST   /v1/admin/tenants/{tenant_id}/resume   200 ACTIVE

Every status change is a conditional update on the old status (tenants-table.md), so two
writers cannot both win. Retries are safe:
- create retried while the tenant is still PROVISIONING with the same quota: 202 again, and the
  provision workflow is started again under the same execution name (a no-op if it runs).
- delete retried while DELETING: 202 again, same execution name.
- suspend on a SUSPENDED tenant: 200.
Workflow execution names come from the item, so a crash between the DynamoDB write and
StartExecution is repaired by the client's retry.

Environment:
    TENANTS_TABLE_NAME            mtdb-dev-tenants
    PLACEMENT_TABLE_NAME          mtdb-dev-placement
    PROVISION_STATE_MACHINE_ARN   provision workflow (CP-05; placeholder until then)
    DELETE_STATE_MACHINE_ARN      delete workflow (CP-06; placeholder until then)

This file runs in Lambda with only boto3, so it cannot import control_plane (CDK). The
constants below copy control_plane/tenants_table.py; tests/test_tenant_api.py checks that they
still match.
"""

import base64
import binascii
import datetime
import json
import logging
import os
import re
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ---- Copied from control_plane/tenants_table.py (checked by the tests) -------------------

PROVISIONING = "PROVISIONING"
ACTIVE = "ACTIVE"
SUSPENDED = "SUSPENDED"
DELETING = "DELETING"
DELETED = "DELETED"

TRANSITIONS = {
    PROVISIONING: frozenset({ACTIVE, DELETING}),
    ACTIVE: frozenset({SUSPENDED, DELETING}),
    SUSPENDED: frozenset({ACTIVE, DELETING}),
    DELETING: frozenset({DELETED}),
    DELETED: frozenset(),
}

DEFAULT_QUOTA = {"requests_per_sec": 10, "burst": 20, "requests_per_day": 100_000}

# ---- Request rules ----------------------------------------------------------------------

TENANT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{2,39}$")
CREATE_KEYS = frozenset({"tenant_id", "quota"})
MAX_BODY_BYTES = 4096

BASE = "/v1/admin/tenants"
ONE = BASE + "/{tenant_id}"


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def not_found(tenant_id: str) -> ApiError:
    return ApiError(404, "TENANT_NOT_FOUND", f"Tenant {tenant_id!r} not found")


def invalid_state(tenant_id: str, status: str, action: str) -> ApiError:
    message = f"Cannot {action} tenant {tenant_id!r} in status {status}"
    return ApiError(409, "INVALID_STATE", message)


# ---- AWS clients (replaced in tests) --------------------------------------------------------

class Aws:
    """The AWS handles the handler uses, built on first use so cold starts stay cheap."""

    def __init__(self, dynamodb=None, sfn=None) -> None:
        self._dynamodb, self._sfn = dynamodb, sfn

    @property
    def dynamodb(self):
        if self._dynamodb is None:
            self._dynamodb = boto3.resource("dynamodb")
        return self._dynamodb

    @property
    def sfn(self):
        if self._sfn is None:
            self._sfn = boto3.client("stepfunctions")
        return self._sfn

    def tenants(self):
        return self.dynamodb.Table(os.environ["TENANTS_TABLE_NAME"])

    def placement(self):
        return self.dynamodb.Table(os.environ["PLACEMENT_TABLE_NAME"])


aws = Aws()


# ---- Helpers ------------------------------------------------------------------------------

def now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _plain(value):
    """DynamoDB Decimals -> int/float, recursively, so json.dumps works."""
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


def response(status: int, body: dict) -> dict:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body),
    }


def error_response(err: ApiError, request_id: str) -> dict:
    return response(
        err.status, {"error": {"code": err.code, "message": err.message, "request_id": request_id}}
    )


def check_tenant_id(tenant_id) -> str:
    if not isinstance(tenant_id, str) or not TENANT_ID_RE.fullmatch(tenant_id):
        raise ApiError(
            400,
            "INVALID_REQUEST",
            "tenant_id must be 3-40 characters: lowercase letters, digits and hyphens, "
            "starting with a letter or digit",
        )
    return tenant_id


def parse_create_body(event: dict) -> tuple[str, dict]:
    raw = event.get("body")
    if raw is None or raw == "":
        raise ApiError(400, "INVALID_REQUEST", "Request body is required")
    if not isinstance(raw, str):
        raise ApiError(400, "INVALID_REQUEST", "Request body must be a string")
    if event.get("isBase64Encoded"):
        try:
            decoded = base64.b64decode(raw, validate=True)
        except (binascii.Error, ValueError):
            raise ApiError(400, "INVALID_REQUEST", "Body is not valid base64 UTF-8") from None
        try:
            raw = decoded.decode("utf-8")
        except UnicodeDecodeError:
            raise ApiError(400, "INVALID_REQUEST", "Body is not valid base64 UTF-8") from None
    if len(raw.encode("utf-8")) > MAX_BODY_BYTES:
        raise ApiError(400, "INVALID_REQUEST", f"Body is larger than {MAX_BODY_BYTES} bytes")
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        raise ApiError(400, "INVALID_REQUEST", "Body is not valid JSON") from None
    if not isinstance(body, dict):
        raise ApiError(400, "INVALID_REQUEST", "Body must be a JSON object")
    extra = sorted(set(body) - CREATE_KEYS)
    if extra:
        raise ApiError(400, "INVALID_REQUEST", f"Unknown fields: {', '.join(extra)}")
    tenant_id = check_tenant_id(body.get("tenant_id"))

    quota_in = body.get("quota", {})
    if quota_in is None:
        quota_in = {}
    if not isinstance(quota_in, dict):
        raise ApiError(400, "INVALID_REQUEST", "quota must be an object")
    extra = sorted(set(quota_in) - set(DEFAULT_QUOTA))
    if extra:
        raise ApiError(400, "INVALID_REQUEST", f"Unknown quota fields: {', '.join(extra)}")
    for key, value in quota_in.items():
        # bool is an int in Python; reject it explicitly.
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ApiError(400, "INVALID_REQUEST", f"quota.{key} must be a positive integer")
    return tenant_id, {**DEFAULT_QUOTA, **quota_in}


def _compact(ts: str) -> str:
    """'2026-12-01T18:02:00Z' -> '20261201T180200Z' (execution names allow no ':')."""
    return ts.replace("-", "").replace(":", "")


# ---- Data access --------------------------------------------------------------------------

def get_item(tenant_id: str) -> dict | None:
    return aws.tenants().get_item(Key={"tenant_id": tenant_id}, ConsistentRead=True).get("Item")


def require_item(tenant_id: str) -> dict:
    item = get_item(tenant_id)
    if item is None:
        raise not_found(tenant_id)
    return item


def placement_for(tenant_id: str) -> dict:
    item = aws.placement().get_item(Key={"tenant_id": tenant_id}).get("Item") or {}
    return {"owner_task": item.get("owner_task"), "lag_ms": _plain(item.get("lag_ms"))}


def to_tenant(item: dict, placement: dict | None = None) -> dict:
    placement = placement or {"owner_task": None, "lag_ms": None}
    return {
        "tenant_id": item["tenant_id"],
        "status": item["status"],
        "schema_ver": _plain(item.get("schema_ver")),
        "owner_task": placement.get("owner_task"),
        "lag_ms": placement.get("lag_ms"),
        "quota": _plain(item.get("quota") or {}),
        "created_at": item.get("created_at"),
        "updated_at": item.get("updated_at"),
    }


def set_status(item: dict, new_status: str) -> dict | None:
    """Conditional status change. Returns the new item, or None if the status moved meanwhile."""
    old = item["status"]
    try:
        result = aws.tenants().update_item(
            Key={"tenant_id": item["tenant_id"]},
            UpdateExpression="SET #s = :new, updated_at = :now",
            ConditionExpression="#s = :old",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":new": new_status, ":old": old, ":now": now_iso()},
            ReturnValues="ALL_NEW",
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return None
        raise
    return result["Attributes"]


def start_workflow(arn_env: str, name: str, payload: dict) -> None:
    """Start a Step Functions execution under a fixed name; an existing one counts as started."""
    try:
        aws.sfn.start_execution(
            stateMachineArn=os.environ[arn_env],
            name=name,
            input=json.dumps(payload, sort_keys=True),
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ExecutionAlreadyExists":
            raise
        logger.info("execution %s already exists; treating as started", name)


def start_provision(item: dict) -> None:
    start_workflow(
        "PROVISION_STATE_MACHINE_ARN",
        f"provision-{item['tenant_id']}-{_compact(item['created_at'])}",
        {"tenant_id": item["tenant_id"], "quota": _plain(item["quota"]),
         "created_at": item["created_at"]},
    )


def start_delete(item: dict) -> None:
    start_workflow(
        "DELETE_STATE_MACHINE_ARN",
        f"delete-{item['tenant_id']}-{_compact(item['updated_at'])}",
        {"tenant_id": item["tenant_id"], "requested_at": item["updated_at"]},
    )


# ---- Routes -------------------------------------------------------------------------------

def list_tenants(event: dict) -> dict:
    table = aws.tenants()
    items, kwargs = [], {}
    while True:
        page = table.scan(**kwargs)
        items.extend(page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    placements = {}
    placement = aws.placement()
    kwargs = {}
    while True:
        page = placement.scan(**kwargs)
        for p in page.get("Items", []):
            placements[p["tenant_id"]] = {
                "owner_task": p.get("owner_task"), "lag_ms": _plain(p.get("lag_ms"))
            }
        if "LastEvaluatedKey" not in page:
            break
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    tenants = [to_tenant(i, placements.get(i["tenant_id"])) for i in items]
    tenants.sort(key=lambda t: t["tenant_id"])
    return response(200, {"tenants": tenants})


def create_tenant(event: dict) -> dict:
    tenant_id, quota = parse_create_body(event)
    now = now_iso()
    item = {
        "tenant_id": tenant_id,
        "status": PROVISIONING,
        "schema_ver": 0,
        "quota": quota,
        "created_at": now,
        "updated_at": now,
    }
    try:
        aws.tenants().put_item(Item=item, ConditionExpression="attribute_not_exists(tenant_id)")
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        existing = get_item(tenant_id)
        # A retry of the same create: still provisioning, same quota. Answer as before.
        if existing and existing["status"] == PROVISIONING and _plain(existing["quota"]) == quota:
            start_provision(existing)
            return response(202, {"tenant": to_tenant(existing)})
        raise ApiError(409, "TENANT_EXISTS", f"Tenant {tenant_id!r} already exists") from None
    start_provision(item)
    return response(202, {"tenant": to_tenant(item)})


def get_tenant(event: dict, tenant_id: str) -> dict:
    item = require_item(tenant_id)
    return response(200, {"tenant": to_tenant(item, placement_for(tenant_id))})


def _change(
    tenant_id: str, target: str, action: str, allowed_from: frozenset, already: frozenset
) -> dict:
    """Move a tenant to `target`; a lost race re-reads and decides again (at most twice).

    `allowed_from` is narrower than TRANSITIONS on purpose: PROVISIONING -> ACTIVE belongs to the
    provision workflow, so an admin "resume" must not do it. `already` answers without a write.
    """
    for _ in range(3):
        item = require_item(tenant_id)
        if item["status"] in already:
            return item
        if item["status"] not in allowed_from:
            raise invalid_state(tenant_id, item["status"], action)
        assert target in TRANSITIONS[item["status"]]
        updated = set_status(item, target)
        if updated is not None:
            return updated
    raise ApiError(409, "INVALID_STATE", f"Tenant {tenant_id!r} is changing; retry")


def suspend_tenant(event: dict, tenant_id: str) -> dict:
    item = _change(tenant_id, SUSPENDED, "suspend", frozenset({ACTIVE}), frozenset({SUSPENDED}))
    return response(200, {"tenant": to_tenant(item, placement_for(tenant_id))})


def resume_tenant(event: dict, tenant_id: str) -> dict:
    # Contract: resuming an ACTIVE tenant is a 409, so there is no idempotent case here.
    item = _change(tenant_id, ACTIVE, "resume", frozenset({SUSPENDED}), frozenset())
    return response(200, {"tenant": to_tenant(item, placement_for(tenant_id))})


def delete_tenant(event: dict, tenant_id: str) -> dict:
    item = _change(
        tenant_id,
        DELETING,
        "delete",
        frozenset({PROVISIONING, ACTIVE, SUSPENDED}),
        frozenset({DELETING, DELETED}),
    )
    if item["status"] == DELETING:
        start_delete(item)
    return response(202, {"tenant": to_tenant(item, placement_for(tenant_id))})


ROUTES = {
    ("GET", BASE): list_tenants,
    ("POST", BASE): create_tenant,
    ("GET", ONE): get_tenant,
    ("DELETE", ONE): delete_tenant,
    ("POST", ONE + "/suspend"): suspend_tenant,
    ("POST", ONE + "/resume"): resume_tenant,
}


def lambda_handler(event, context):
    request_id = (event.get("requestContext") or {}).get("requestId") or getattr(
        context, "aws_request_id", "unknown"
    )
    method, resource = event.get("httpMethod"), event.get("resource")
    try:
        route = ROUTES.get((method, resource))
        if route is None:
            raise ApiError(404, "NOT_FOUND", f"No route for {method} {resource}")
        if "{tenant_id}" in resource:
            tenant_id = check_tenant_id((event.get("pathParameters") or {}).get("tenant_id"))
            result = route(event, tenant_id)
        else:
            result = route(event)
        logger.info(json.dumps({"request_id": request_id, "route": f"{method} {resource}",
                                "status": result["statusCode"]}))
        return result
    except ApiError as err:
        logger.info(json.dumps({"request_id": request_id, "route": f"{method} {resource}",
                                "status": err.status, "code": err.code}))
        return error_response(err, request_id)
    except Exception:
        logger.exception("request %s failed", request_id)
        return error_response(ApiError(500, "INTERNAL", "Internal error"), request_id)
