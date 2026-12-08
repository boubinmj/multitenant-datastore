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
    EDGE_STACK_NAME               EdgeStack; its `ApiId` output names the API for usage plans

Side effects on the edge (ID-07, docs/interfaces/tenant-api.md): create makes the tenant's usage
plan + API key (usage_plans.ensure), delete removes them (usage_plans.remove). Both are
idempotent and run again on a retried request.

This file runs in Lambda with only boto3, so it cannot import control_plane (CDK). The
constants below copy control_plane/tenants_table.py; tests/test_tenant_api.py checks that they
still match.
"""

from __future__ import annotations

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

try:  # package import in tests; top-level module in the Lambda bundle
    from . import usage_plans
except ImportError:
    import usage_plans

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

STATUS_INDEX_NAME = "ByStatus"

# ---- Request rules ----------------------------------------------------------------------

# Used with fullmatch(): `$` alone would also accept a trailing newline ("acme-corp\n").
TENANT_ID_RE = re.compile(r"[a-z0-9][a-z0-9-]{2,39}")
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

    def __init__(self, dynamodb=None, sfn=None, apigw=None, edge_api_id=None) -> None:
        self._dynamodb, self._sfn = dynamodb, sfn
        self._apigw, self._edge_api_id = apigw, edge_api_id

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

    @property
    def apigw(self):
        if self._apigw is None:
            self._apigw = boto3.client("apigateway")
        return self._apigw

    def edge_api_id(self) -> str:
        """The edge REST API id, from the edge stack's `ApiId` output (cached per container)."""
        if self._edge_api_id is None:
            stack = os.environ.get("EDGE_STACK_NAME", "EdgeStack")
            cfn = boto3.client("cloudformation")
            outputs = cfn.describe_stacks(StackName=stack)["Stacks"][0].get("Outputs", [])
            ids = [o["OutputValue"] for o in outputs if o["OutputKey"] == "ApiId"]
            if not ids:
                raise RuntimeError(f"stack {stack} has no ApiId output")
            self._edge_api_id = ids[0]
        return self._edge_api_id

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
        raise ApiError(400, "INVALID_REQUEST", "Request body must be a JSON string")
    if event.get("isBase64Encoded"):
        # Bound the work before decoding: base64 is 4 chars per 3 bytes.
        if len(raw) > (MAX_BODY_BYTES + 2) // 3 * 4:
            raise ApiError(400, "INVALID_REQUEST", f"Body is larger than {MAX_BODY_BYTES} bytes")
        try:
            # validate=True rejects characters outside the base64 alphabet instead of
            # silently skipping them.
            data = base64.b64decode(raw, validate=True)
        except (ValueError, binascii.Error):
            raise ApiError(400, "INVALID_REQUEST", "Body is not valid base64") from None
    else:
        data = raw.encode("utf-8")
    # The limit applies to the decoded payload, whichever way it arrived.
    if len(data) > MAX_BODY_BYTES:
        raise ApiError(400, "INVALID_REQUEST", f"Body is larger than {MAX_BODY_BYTES} bytes")
    try:
        raw = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ApiError(400, "INVALID_REQUEST", "Body is not valid UTF-8") from None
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


# An execution in one of these states is (or was) doing the job: a retry must not start another.
LIVE_EXECUTION_STATES = frozenset({"RUNNING", "SUCCEEDED", "PENDING_REDRIVE"})
# Failed / timed-out / aborted runs after which a retry gives up and needs a person.
MAX_WORKFLOW_ATTEMPTS = 5


def execution_arn(state_machine_arn: str, name: str) -> str:
    # arn:aws:states:REGION:ACCOUNT:stateMachine:SM -> arn:aws:states:REGION:ACCOUNT:execution:SM:NAME
    return state_machine_arn.replace(":stateMachine:", ":execution:", 1) + ":" + name


def start_workflow(arn_env: str, base_name: str, payload: dict) -> str:
    """Make sure one live execution exists for this request, and return its name.

    Attempt names are deterministic: `base`, `base-r1`, `base-r2`, ... A Standard execution name
    can never be reused, so when an attempt already exists we look at it:
    - RUNNING / SUCCEEDED (or waiting for a redrive): the job is in hand; nothing to start.
    - FAILED / TIMED_OUT / ABORTED: move on to the next attempt name and start that.
    Concurrent retries walk the same names, so they converge on one execution.
    """
    state_machine_arn = os.environ[arn_env]
    body = json.dumps(payload, sort_keys=True)
    for attempt in range(MAX_WORKFLOW_ATTEMPTS):
        name = base_name if attempt == 0 else f"{base_name}-r{attempt}"
        try:
            aws.sfn.start_execution(stateMachineArn=state_machine_arn, name=name, input=body)
            logger.info(json.dumps({"workflow": name, "action": "started"}))
            return name
        except ClientError as e:
            if e.response["Error"]["Code"] != "ExecutionAlreadyExists":
                raise
        status = aws.sfn.describe_execution(
            executionArn=execution_arn(state_machine_arn, name)
        )["status"]
        if status in LIVE_EXECUTION_STATES:
            logger.info(json.dumps({"workflow": name, "action": "exists", "status": status}))
            return name
        logger.warning(json.dumps({"workflow": name, "action": "retry", "status": status}))
    raise ApiError(
        500,
        "WORKFLOW_FAILED",
        f"Workflow {base_name} failed {MAX_WORKFLOW_ATTEMPTS} times; needs an operator",
    )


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


def ensure_usage_plan(item: dict) -> None:
    tenant_id = item["tenant_id"]
    lim = usage_plans.ensure(aws.apigw, aws.edge_api_id(), tenant_id, _plain(item["quota"]))
    logger.info(json.dumps({"usage_plan": "ensure", "tenant_id": tenant_id, **lim}))


def remove_usage_plan(tenant_id: str) -> None:
    usage_plans.remove(aws.apigw, tenant_id)
    logger.info(json.dumps({"usage_plan": "remove", "tenant_id": tenant_id}))


def placements_for(tenant_ids: list[str]) -> dict[str, dict]:
    """BatchGetItem the placement rows for these tenants (100 keys per call)."""
    table_name = os.environ["PLACEMENT_TABLE_NAME"]
    found: dict[str, dict] = {}
    for start in range(0, len(tenant_ids), 100):
        request = {
            table_name: {
                "Keys": [{"tenant_id": t} for t in tenant_ids[start : start + 100]],
                "ProjectionExpression": "tenant_id, owner_task, lag_ms",
            }
        }
        for _ in range(5):
            page = aws.dynamodb.batch_get_item(RequestItems=request)
            for p in page.get("Responses", {}).get(table_name, []):
                found[p["tenant_id"]] = {
                    "owner_task": p.get("owner_task"),
                    "lag_ms": _plain(p.get("lag_ms")),
                }
            request = page.get("UnprocessedKeys") or {}
            if not request:
                break
        else:
            raise RuntimeError("placement BatchGetItem left unprocessed keys")
    return found


# ---- Routes -------------------------------------------------------------------------------

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 100


def _encode_cursor(last_key: dict, status: str | None) -> str:
    raw = json.dumps({"k": last_key, "s": status}, sort_keys=True, separators=(",", ":"))
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


def _decode_cursor(cursor: str, status: str | None) -> dict:
    """Opaque cursor -> ExclusiveStartKey. Bound to the `status` filter it was issued for."""
    bad = ApiError(400, "INVALID_REQUEST", "cursor is not valid for this request")
    if len(cursor) > 512:
        raise bad
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
    except (ValueError, UnicodeDecodeError, binascii.Error):
        raise bad from None
    if not isinstance(data, dict) or set(data) != {"k", "s"} or data["s"] != status:
        raise bad
    key = data["k"]
    expected = {"tenant_id"} if status is None else {"tenant_id", "status"}
    if not isinstance(key, dict) or set(key) != expected:
        raise bad
    if not isinstance(key["tenant_id"], str) or not TENANT_ID_RE.fullmatch(key["tenant_id"]):
        raise bad
    if status is not None and key["status"] != status:
        raise bad
    return key


def _page_size(params: dict) -> int:
    raw = params.get("limit")
    if raw is None:
        return DEFAULT_PAGE_SIZE
    if not isinstance(raw, str) or not raw.isdigit() or not 1 <= int(raw) <= MAX_PAGE_SIZE:
        raise ApiError(400, "INVALID_REQUEST", f"limit must be 1-{MAX_PAGE_SIZE}")
    return int(raw)


def list_tenants(event: dict) -> dict:
    """One page of tenants: `?limit=` (default 50, max 100), `?cursor=` from `next_cursor`.

    `?status=ACTIVE` reads the ByStatus index, so that list is in tenant_id order across pages.
    Without it the table is scanned: each page is sorted by tenant_id, but pages are in
    DynamoDB's own order. Each call reads at most `limit` items, so it stays bounded.
    """
    params = event.get("queryStringParameters") or {}
    status = params.get("status")
    if status is not None and status not in TRANSITIONS:
        raise ApiError(400, "INVALID_REQUEST", f"status must be one of {', '.join(TRANSITIONS)}")
    kwargs: dict = {"Limit": _page_size(params)}
    if params.get("cursor"):
        kwargs["ExclusiveStartKey"] = _decode_cursor(params["cursor"], status)
    table = aws.tenants()
    if status is not None:
        page = table.query(
            IndexName=STATUS_INDEX_NAME,
            KeyConditionExpression="#s = :s",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":s": status},
            **kwargs,
        )
    else:
        page = table.scan(**kwargs)
    items = page.get("Items", [])
    placements = placements_for([i["tenant_id"] for i in items])
    tenants = [to_tenant(i, placements.get(i["tenant_id"])) for i in items]
    tenants.sort(key=lambda t: t["tenant_id"])
    last = page.get("LastEvaluatedKey")
    next_cursor = _encode_cursor(last, status) if last else None
    return response(200, {"tenants": tenants, "next_cursor": next_cursor})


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
            ensure_usage_plan(existing)
            start_provision(existing)
            return response(202, {"tenant": to_tenant(existing)})
        raise ApiError(409, "TENANT_EXISTS", f"Tenant {tenant_id!r} already exists") from None
    ensure_usage_plan(item)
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
        remove_usage_plan(tenant_id)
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
