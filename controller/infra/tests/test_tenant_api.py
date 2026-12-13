"""CP-04 tenant API Lambda: route behaviour against moto (DynamoDB + Step Functions).

No AWS account needed. The tables are created with the same keys as CP-02 / CP-03.
"""

import base64
import importlib.util
import json
from pathlib import Path

import boto3
import pytest
from lambdas.tenant_api import handler, usage_plans
from moto import mock_aws

import control_plane.tenants_table as contract

REGION = "us-east-2"
TENANTS = "mtdb-dev-tenants"
PLACEMENT = "mtdb-dev-placement"
ROLE = "arn:aws:iam::123456789012:role/sfn"


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("TENANTS_TABLE_NAME", TENANTS)
    monkeypatch.setenv("PLACEMENT_TABLE_NAME", PLACEMENT)
    with mock_aws():
        ddb = boto3.resource("dynamodb", region_name=REGION)
        key = [{"AttributeName": "tenant_id", "KeyType": "HASH"}]
        ddb.create_table(  # same keys and ByStatus index as CP-02
            TableName=TENANTS,
            KeySchema=key,
            AttributeDefinitions=[
                {"AttributeName": "tenant_id", "AttributeType": "S"},
                {"AttributeName": "status", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": contract.STATUS_INDEX_NAME,
                    "KeySchema": [
                        {"AttributeName": "status", "KeyType": "HASH"},
                        {"AttributeName": "tenant_id", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        ddb.create_table(
            TableName=PLACEMENT,
            KeySchema=key,
            AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        sfn = boto3.client("stepfunctions", region_name=REGION)
        definition = json.dumps({"StartAt": "Done", "States": {"Done": {"Type": "Succeed"}}})
        for var, name in (
            ("PROVISION_STATE_MACHINE_ARN", "provision"),
            ("DELETE_STATE_MACHINE_ARN", "delete"),
        ):
            arn = sfn.create_state_machine(name=name, definition=definition, roleArn=ROLE)[
                "stateMachineArn"
            ]
            monkeypatch.setenv(var, arn)
        apigw = boto3.client("apigateway", region_name=REGION)
        api_id = apigw.create_rest_api(name="mtds-api")["id"]
        monkeypatch.setattr(
            handler, "aws", handler.Aws(dynamodb=ddb, sfn=sfn, apigw=apigw, edge_api_id=api_id)
        )
        yield {"ddb": ddb, "sfn": sfn, "apigw": apigw, "api_id": api_id}


def call(method, resource, tenant_id=None, body=None, **extra):
    event = {
        "httpMethod": method,
        "resource": resource,
        "pathParameters": {"tenant_id": tenant_id} if tenant_id is not None else None,
        "body": body if body is None or isinstance(body, str) else json.dumps(body),
        "requestContext": {"requestId": "req-1", "authorizer": {"role": "admin"}},
        **extra,
    }
    result = handler.lambda_handler(event, None)
    assert result["headers"] == {"Content-Type": "application/json"}
    return result["statusCode"], json.loads(result["body"])


def create(tenant_id="acme-corp", **quota):
    body = {"tenant_id": tenant_id}
    if quota:
        body["quota"] = quota
    return call("POST", "/v1/admin/tenants", body=body)


def executions(env, var):
    import os

    return env["sfn"].list_executions(stateMachineArn=os.environ[var])["executions"]


def set_status(env, tenant_id, status):
    env["ddb"].Table(TENANTS).update_item(
        Key={"tenant_id": tenant_id},
        UpdateExpression="SET #s = :s",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": status},
    )


def tenant_path(suffix=""):
    return "/v1/admin/tenants/{tenant_id}" + suffix


# ---- Contract with control_plane/tenants_table.py -----------------------------------------


def test_handler_constants_match_tenants_table():
    assert handler.TRANSITIONS == contract.TRANSITIONS
    assert handler.DEFAULT_QUOTA == contract.DEFAULT_QUOTA
    assert handler.STATUS_INDEX_NAME == contract.STATUS_INDEX_NAME
    assert set(handler.TRANSITIONS) == set(contract.STATUSES)


EDGE_TENANT_USAGE = (
    Path(__file__).resolve().parents[3] / "edge" / "infra" / "edge_api" / "tenant_usage.py"
)


def test_usage_plan_names_match_edge_tool_and_authorizer():
    spec = importlib.util.spec_from_file_location("edge_tenant_usage", EDGE_TENANT_USAGE)
    edge = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(edge)
    assert usage_plans.USAGE_KEY_PREFIX == edge.USAGE_KEY_PREFIX
    assert usage_plans.STAGE == edge.STAGE
    for tid in ("acme-corp", "x"):
        assert usage_plans.plan_name(tid) == edge.plan_name(tid)
        assert usage_plans.usage_key_for(tid) == edge.usage_key_for(tid)
    for quota in ({}, {"requests_per_sec": 2}, contract.DEFAULT_QUOTA):
        assert usage_plans.limits_from_quota(quota) == edge.limits_from_item({"quota": quota})


# ---- Create ---------------------------------------------------------------------------


def test_create_writes_provisioning_item_and_starts_provision(env):
    status, body = create(requests_per_sec=5)
    assert status == 202
    t = body["tenant"]
    assert t["tenant_id"] == "acme-corp"
    assert t["status"] == "PROVISIONING"
    assert t["schema_ver"] == 0
    assert t["quota"] == {"requests_per_sec": 5, "burst": 20, "requests_per_day": 100000}
    assert t["owner_task"] is None and t["lag_ms"] is None
    assert t["created_at"] == t["updated_at"] and t["created_at"].endswith("Z")

    item = env["ddb"].Table(TENANTS).get_item(Key={"tenant_id": "acme-corp"})["Item"]
    assert item["status"] == "PROVISIONING"
    assert set(item) <= set(contract.ITEM_ATTRIBUTES)
    required = {k for k, (_, req) in contract.ITEM_ATTRIBUTES.items() if req}
    assert required <= set(item)

    runs = executions(env, "PROVISION_STATE_MACHINE_ARN")
    assert len(runs) == 1
    assert runs[0]["name"].startswith("provision-acme-corp-")
    described = env["sfn"].describe_execution(executionArn=runs[0]["executionArn"])
    assert json.loads(described["input"]) == {
        "tenant_id": "acme-corp",
        "quota": t["quota"],
        "created_at": t["created_at"],
    }


def test_create_defaults_quota_when_missing(env):
    status, body = create()
    assert status == 202
    assert body["tenant"]["quota"] == contract.DEFAULT_QUOTA


def test_create_retry_is_idempotent(env):
    assert create(requests_per_sec=5)[0] == 202
    status, body = create(requests_per_sec=5)
    assert status == 202
    assert body["tenant"]["status"] == "PROVISIONING"
    assert len(executions(env, "PROVISION_STATE_MACHINE_ARN")) == 1


def test_create_duplicate_with_different_quota_is_409(env):
    create(requests_per_sec=5)
    status, body = create(requests_per_sec=50)
    assert status == 409
    assert body["error"]["code"] == "TENANT_EXISTS"


def test_create_existing_active_tenant_is_409(env):
    create()
    set_status(env, "acme-corp", "ACTIVE")
    status, body = create()
    assert status == 409 and body["error"]["code"] == "TENANT_EXISTS"


def test_create_repairs_missing_execution_on_retry(env, monkeypatch):
    """The item was written but StartExecution failed: the client's retry starts it."""
    real = handler.start_provision

    def boom(item):
        raise RuntimeError("sfn down")

    monkeypatch.setattr(handler, "start_provision", boom)
    status, body = create()
    assert status == 500 and body["error"]["code"] == "INTERNAL"
    assert body["error"]["request_id"] == "req-1"
    assert executions(env, "PROVISION_STATE_MACHINE_ARN") == []

    monkeypatch.setattr(handler, "start_provision", real)
    assert create()[0] == 202
    assert len(executions(env, "PROVISION_STATE_MACHINE_ARN")) == 1


@pytest.mark.parametrize(
    "body",
    [
        None,
        "",
        "not json",
        "[1, 2]",
        {"quota": {}},
        {"tenant_id": "AB"},
        {"tenant_id": "Acme"},
        {"tenant_id": "-acme"},
        {"tenant_id": "a" * 41},
        {"tenant_id": "acme_corp"},
        {"tenant_id": "acme-corp\n"},
        {"tenant_id": 42},
        {"tenant_id": "acme-corp", "extra": 1},
        {"tenant_id": "acme-corp", "quota": []},
        {"tenant_id": "acme-corp", "quota": {"requests_per_sec": 0}},
        {"tenant_id": "acme-corp", "quota": {"requests_per_sec": -1}},
        {"tenant_id": "acme-corp", "quota": {"requests_per_sec": 1.5}},
        {"tenant_id": "acme-corp", "quota": {"requests_per_sec": "10"}},
        {"tenant_id": "acme-corp", "quota": {"requests_per_sec": True}},
        {"tenant_id": "acme-corp", "quota": {"storage_gb": 5}},
    ],
)
def test_create_rejects_bad_body(env, body):
    status, out = call("POST", "/v1/admin/tenants", body=body)
    assert status == 400
    assert out["error"]["code"] == "INVALID_REQUEST"
    assert out["error"]["request_id"] == "req-1"
    assert env["ddb"].Table(TENANTS).scan()["Items"] == []


def usage_plan(env, tenant_id):
    name = usage_plans.plan_name(tenant_id)
    plans = [p for p in env["apigw"].get_usage_plans()["items"] if p["name"] == name]
    keys = [k for k in env["apigw"].get_api_keys(includeValues=True)["items"] if k["name"] == name]
    return (plans[0] if plans else None), (keys[0] if keys else None)


def test_create_makes_usage_plan_and_key(env):
    create(requests_per_sec=5, burst=7, requests_per_day=500)
    plan, key = usage_plan(env, "acme-corp")
    assert plan["apiStages"] == [{"apiId": env["api_id"], "stage": "dev"}]
    assert plan["throttle"] == {"rateLimit": 5.0, "burstLimit": 7}
    assert plan["quota"]["limit"] == 500 and plan["quota"]["period"] == "DAY"
    assert key["value"] == usage_plans.usage_key_for("acme-corp")
    linked = env["apigw"].get_usage_plan_keys(usagePlanId=plan["id"])["items"]
    assert [k["id"] for k in linked] == [key["id"]]


def test_create_retry_does_not_duplicate_usage_plan(env):
    create()
    create()
    plans = [p for p in env["apigw"].get_usage_plans()["items"] if p["name"].endswith("acme-corp")]
    assert len(plans) == 1
    assert len(env["apigw"].get_api_keys()["items"]) == 1


def test_create_usage_plan_failure_is_500_and_retry_repairs(env, monkeypatch):
    real = usage_plans.ensure

    def boom(*args):
        raise RuntimeError("apigateway down")

    monkeypatch.setattr(usage_plans, "ensure", boom)
    assert create()[0] == 500
    assert executions(env, "PROVISION_STATE_MACHINE_ARN") == []

    monkeypatch.setattr(usage_plans, "ensure", real)
    assert create()[0] == 202
    assert usage_plan(env, "acme-corp")[0] is not None
    assert len(executions(env, "PROVISION_STATE_MACHINE_ARN")) == 1


def test_create_rejects_non_string_body(env):
    status, out = call("POST", "/v1/admin/tenants", body=None, **{})
    assert status == 400
    event = {
        "httpMethod": "POST",
        "resource": "/v1/admin/tenants",
        "body": {"tenant_id": "acme-corp"},  # a dict, not the JSON string API Gateway sends
        "requestContext": {"requestId": "req-1"},
    }
    result = handler.lambda_handler(event, None)
    assert result["statusCode"] == 400
    assert json.loads(result["body"])["error"]["code"] == "INVALID_REQUEST"


@pytest.mark.parametrize(
    "raw",
    [
        "eyJ0ZW5hbnRfaWQiOiAiYWNtZS1jb3JwIn0=!!",  # junk the lenient decoder would skip
        "eyJ0ZW5hbn$RfaWQiOiAiYWNtZS1jb3JwIn0=",
        "not base64 at all",
        base64.b64encode(b"\xff\xfe").decode(),  # valid base64, not UTF-8
    ],
)
def test_create_rejects_bad_base64(env, raw):
    status, out = call("POST", "/v1/admin/tenants", body=raw, isBase64Encoded=True)
    assert status == 400 and out["error"]["code"] == "INVALID_REQUEST"


def test_base64_size_limit_applies_to_decoded_payload(env):
    # 3000 decoded bytes is under the 4096 limit, though the encoded form is 4000 chars.
    body = json.dumps({"tenant_id": "acme-corp", "quota": {}}).ljust(3000)
    raw = base64.b64encode(body.encode()).decode()
    assert len(raw) == 4000
    assert call("POST", "/v1/admin/tenants", body=raw, isBase64Encoded=True)[0] == 202
    big = base64.b64encode(b" " * 4097).decode()
    status, out = call("POST", "/v1/admin/tenants", body=big, isBase64Encoded=True)
    assert status == 400 and "larger" in out["error"]["message"]


def test_create_rejects_oversized_body(env):
    status, out = call("POST", "/v1/admin/tenants", body="x" * 5000)
    assert status == 400 and out["error"]["code"] == "INVALID_REQUEST"


def test_create_accepts_base64_body(env):
    raw = base64.b64encode(json.dumps({"tenant_id": "acme-corp"}).encode()).decode()
    status, _ = call("POST", "/v1/admin/tenants", body=raw, isBase64Encoded=True)
    assert status == 202


# ---- Get / list -----------------------------------------------------------------------


def test_get_includes_placement(env):
    create()
    env["ddb"].Table(PLACEMENT).put_item(
        Item={"tenant_id": "acme-corp", "owner_task": "worker-1/7f3a", "epoch": 3, "lag_ms": 42}
    )
    status, body = call("GET", tenant_path(), "acme-corp")
    assert status == 200
    assert body["tenant"]["owner_task"] == "worker-1/7f3a"
    assert body["tenant"]["lag_ms"] == 42


def test_get_unplaced_tenant_has_null_placement(env):
    create()
    _, body = call("GET", tenant_path(), "acme-corp")
    assert body["tenant"]["owner_task"] is None and body["tenant"]["lag_ms"] is None


def test_get_unknown_is_404(env):
    status, body = call("GET", tenant_path(), "nobody")
    assert status == 404 and body["error"]["code"] == "TENANT_NOT_FOUND"


@pytest.mark.parametrize("tenant_id", ["NOPE!", "acme-corp\n", "", None])
def test_get_invalid_id_is_400(env, tenant_id):
    status, body = call("GET", tenant_path(), tenant_id)
    assert status == 400 and body["error"]["code"] == "INVALID_REQUEST"


def test_list_is_sorted_with_placement(env):
    for tid in ("zeta-co", "acme-corp", "mid-co"):
        create(tid)
    env["ddb"].Table(PLACEMENT).put_item(Item={"tenant_id": "mid-co", "owner_task": "w-2"})
    status, body = call("GET", "/v1/admin/tenants")
    assert status == 200
    assert [t["tenant_id"] for t in body["tenants"]] == ["acme-corp", "mid-co", "zeta-co"]
    assert [t["owner_task"] for t in body["tenants"]] == [None, "w-2", None]


def test_list_filters_by_status_with_index(env, monkeypatch):
    for tid in ("acme-corp", "beta-co", "gamma-co"):
        create(tid)
    set_status(env, "beta-co", "ACTIVE")
    seen = {}
    real_tenants = handler.aws.tenants

    def spy():
        table = real_tenants()
        real_query = table.query

        def query(**kwargs):
            seen.update(kwargs)
            return real_query(**kwargs)

        table.query = query
        return table

    monkeypatch.setattr(handler.aws, "tenants", spy)
    status, body = call("GET", "/v1/admin/tenants", queryStringParameters={"status": "ACTIVE"})
    assert status == 200
    assert [t["tenant_id"] for t in body["tenants"]] == ["beta-co"]
    assert seen["IndexName"] == "ByStatus"


def test_list_bad_status_filter_is_400(env):
    status, body = call("GET", "/v1/admin/tenants", queryStringParameters={"status": "nope"})
    assert status == 400 and body["error"]["code"] == "INVALID_REQUEST"


def put_tenants(env, ids, status="ACTIVE"):
    with env["ddb"].Table(TENANTS).batch_writer() as batch:
        for tid in ids:
            batch.put_item(Item={"tenant_id": tid, "status": status, "schema_ver": 0,
                                 "quota": {}, "created_at": "x", "updated_at": "x"})


def list_page(**params):
    return call("GET", "/v1/admin/tenants", queryStringParameters=params or None)


def test_list_batches_placement_lookups(env, monkeypatch):
    ids = [f"tenant-{i:03d}" for i in range(150)]
    put_tenants(env, ids)
    env["ddb"].Table(PLACEMENT).put_item(Item={"tenant_id": "tenant-149", "owner_task": "w-9"})
    calls = []
    real = handler.aws.dynamodb.batch_get_item

    def spy(**kwargs):
        calls.append(sum(len(v["Keys"]) for v in kwargs["RequestItems"].values()))
        return real(**kwargs)

    monkeypatch.setattr(handler.aws.dynamodb, "batch_get_item", spy)
    monkeypatch.setattr(
        handler.aws, "placement", lambda: pytest.fail("no per-tenant placement reads in list")
    )
    seen, cursor = {}, None
    while True:
        status, body = list_page(limit="100", **({"cursor": cursor} if cursor else {}))
        assert status == 200
        seen.update({t["tenant_id"]: t for t in body["tenants"]})
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert sorted(seen) == ids
    assert all(n <= 100 for n in calls)
    assert seen["tenant-149"]["owner_task"] == "w-9"


def test_list_is_paginated_and_bounded(env, monkeypatch):
    ids = [f"tenant-{i:03d}" for i in range(120)]
    put_tenants(env, ids)
    limits = []
    real_tenants = handler.aws.tenants

    def spy():
        table = real_tenants()
        real_scan = table.scan

        def scan(**kwargs):
            limits.append(kwargs.get("Limit"))
            return real_scan(**kwargs)

        table.scan = scan
        return table

    monkeypatch.setattr(handler.aws, "tenants", spy)
    pages, cursor = [], None
    while True:
        _, body = list_page(**({"cursor": cursor} if cursor else {}))
        pages.append([t["tenant_id"] for t in body["tenants"]])
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert [len(p) for p in pages[:2]] == [50, 50]
    assert sorted(sum(pages, [])) == ids  # every tenant once, none twice
    assert set(limits) == {50}  # one bounded read per request
    assert all(p == sorted(p) for p in pages)


def test_list_status_filter_pages_in_tenant_id_order(env):
    put_tenants(env, [f"act-{i:02d}" for i in range(7)], "ACTIVE")
    put_tenants(env, [f"sus-{i:02d}" for i in range(3)], "SUSPENDED")
    out, cursor = [], None
    while True:
        params = {"status": "ACTIVE", "limit": "3", **({"cursor": cursor} if cursor else {})}
        _, body = list_page(**params)
        out += [t["tenant_id"] for t in body["tenants"]]
        cursor = body["next_cursor"]
        if cursor is None:
            break
    assert out == [f"act-{i:02d}" for i in range(7)]


@pytest.mark.parametrize("limit", ["0", "101", "-1", "ten", "1.5", ""])
def test_list_bad_limit_is_400(env, limit):
    status, body = list_page(limit=limit)
    assert status == 400 and body["error"]["code"] == "INVALID_REQUEST"


def test_list_rejects_bad_or_mismatched_cursor(env):
    put_tenants(env, [f"tenant-{i}" for i in range(5)])
    _, body = list_page(limit="2")
    good = body["next_cursor"]
    assert good
    forged = base64.urlsafe_b64encode(
        json.dumps({"k": {"tenant_id": "x", "evil": "y"}, "s": None}).encode()
    ).decode()
    for cursor in ("garbage!!", "e30", forged, "A" * 600):
        status, out = list_page(cursor=cursor)
        assert status == 400 and out["error"]["code"] == "INVALID_REQUEST", cursor
    # A cursor from the unfiltered list is not valid for a status-filtered one.
    status, out = list_page(cursor=good, status="ACTIVE")
    assert status == 400


def test_list_empty(env):
    assert call("GET", "/v1/admin/tenants") == (200, {"tenants": [], "next_cursor": None})


# ---- Suspend / resume ------------------------------------------------------------------


def test_suspend_then_resume(env):
    create()
    set_status(env, "acme-corp", "ACTIVE")
    status, body = call("POST", tenant_path("/suspend"), "acme-corp")
    assert status == 200 and body["tenant"]["status"] == "SUSPENDED"
    status, body = call("POST", tenant_path("/resume"), "acme-corp")
    assert status == 200 and body["tenant"]["status"] == "ACTIVE"
    item = env["ddb"].Table(TENANTS).get_item(Key={"tenant_id": "acme-corp"})["Item"]
    assert item["status"] == "ACTIVE"


def test_suspend_is_idempotent(env):
    create()
    set_status(env, "acme-corp", "SUSPENDED")
    status, body = call("POST", tenant_path("/suspend"), "acme-corp")
    assert status == 200 and body["tenant"]["status"] == "SUSPENDED"


@pytest.mark.parametrize("start", ["PROVISIONING", "DELETING", "DELETED"])
def test_suspend_from_wrong_state_is_409(env, start):
    create()
    set_status(env, "acme-corp", start)
    status, body = call("POST", tenant_path("/suspend"), "acme-corp")
    assert status == 409 and body["error"]["code"] == "INVALID_STATE"


@pytest.mark.parametrize("start", ["ACTIVE", "PROVISIONING", "DELETING", "DELETED"])
def test_resume_from_wrong_state_is_409(env, start):
    create()
    set_status(env, "acme-corp", start)
    status, body = call("POST", tenant_path("/resume"), "acme-corp")
    assert status == 409 and body["error"]["code"] == "INVALID_STATE"


def test_suspend_unknown_is_404(env):
    status, body = call("POST", tenant_path("/suspend"), "nobody")
    assert status == 404 and body["error"]["code"] == "TENANT_NOT_FOUND"


def test_lost_race_rereads_and_decides_again(env, monkeypatch):
    """Another writer suspends between our read and our conditional write."""
    create()
    set_status(env, "acme-corp", "ACTIVE")
    real = handler.set_status
    calls = []

    def racing(item, new_status):
        if not calls:
            calls.append(1)
            set_status(env, "acme-corp", "SUSPENDED")  # the other writer wins
        return real(item, new_status)

    monkeypatch.setattr(handler, "set_status", racing)
    status, body = call("POST", tenant_path("/suspend"), "acme-corp")
    assert status == 200 and body["tenant"]["status"] == "SUSPENDED"


# ---- Delete ---------------------------------------------------------------------------


@pytest.mark.parametrize("start", ["ACTIVE", "SUSPENDED", "PROVISIONING"])
def test_delete_marks_deleting_and_starts_workflow(env, start):
    create()
    set_status(env, "acme-corp", start)
    status, body = call("DELETE", tenant_path(), "acme-corp")
    assert status == 202 and body["tenant"]["status"] == "DELETING"
    runs = executions(env, "DELETE_STATE_MACHINE_ARN")
    assert len(runs) == 1 and runs[0]["name"].startswith("delete-acme-corp-")


def test_delete_removes_usage_plan_and_key(env):
    create()
    set_status(env, "acme-corp", "ACTIVE")
    assert usage_plan(env, "acme-corp") != (None, None)
    assert call("DELETE", tenant_path(), "acme-corp")[0] == 202
    assert usage_plan(env, "acme-corp") == (None, None)
    # A retry finds nothing to remove and still answers 202.
    assert call("DELETE", tenant_path(), "acme-corp")[0] == 202


def test_delete_retry_is_idempotent(env):
    create()
    set_status(env, "acme-corp", "ACTIVE")
    assert call("DELETE", tenant_path(), "acme-corp")[0] == 202
    status, body = call("DELETE", tenant_path(), "acme-corp")
    assert status == 202 and body["tenant"]["status"] == "DELETING"
    assert len(executions(env, "DELETE_STATE_MACHINE_ARN")) == 1


def test_delete_already_deleted_is_202_without_workflow(env):
    create()
    set_status(env, "acme-corp", "DELETED")
    status, body = call("DELETE", tenant_path(), "acme-corp")
    assert status == 202 and body["tenant"]["status"] == "DELETED"
    assert executions(env, "DELETE_STATE_MACHINE_ARN") == []


def test_delete_unknown_is_404(env):
    status, body = call("DELETE", tenant_path(), "nobody")
    assert status == 404 and body["error"]["code"] == "TENANT_NOT_FOUND"


# ---- Routing / errors ---------------------------------------------------------------------


def test_unknown_route_is_404(env):
    status, body = call("PATCH", "/v1/admin/tenants")
    assert status == 404 and body["error"]["code"] == "NOT_FOUND"


def test_aws_failure_is_500_with_request_id(env, monkeypatch):
    monkeypatch.setenv("TENANTS_TABLE_NAME", "does-not-exist")
    status, body = call("GET", "/v1/admin/tenants")
    assert status == 500
    assert body["error"] == {"code": "INTERNAL", "message": "Internal error", "request_id": "req-1"}


def test_delete_usage_plan_failure_is_500_and_retry_repairs(env, monkeypatch):
    create()
    set_status(env, "acme-corp", "ACTIVE")
    real = usage_plans.remove

    def boom(*args):
        raise RuntimeError("apigateway down")

    monkeypatch.setattr(usage_plans, "remove", boom)
    assert call("DELETE", tenant_path(), "acme-corp")[0] == 500
    assert executions(env, "DELETE_STATE_MACHINE_ARN") == []

    monkeypatch.setattr(usage_plans, "remove", real)
    status, body = call("DELETE", tenant_path(), "acme-corp")
    assert status == 202 and body["tenant"]["status"] == "DELETING"
    assert usage_plan(env, "acme-corp") == (None, None)
    assert len(executions(env, "DELETE_STATE_MACHINE_ARN")) == 1



# ---- Failed workflows are restarted on retry ------------------------------------------------


def stop(env, var, name):
    import os

    arn = handler.execution_arn(os.environ[var], name)
    env["sfn"].stop_execution(executionArn=arn, error="Boom", cause="test")


def test_create_retry_restarts_a_failed_provision(env):
    create()
    (run,) = executions(env, "PROVISION_STATE_MACHINE_ARN")
    stop(env, "PROVISION_STATE_MACHINE_ARN", run["name"])  # ABORTED, like a failed run

    status, body = create()
    assert status == 202 and body["tenant"]["status"] == "PROVISIONING"
    names = sorted(e["name"] for e in executions(env, "PROVISION_STATE_MACHINE_ARN"))
    assert names == [run["name"], run["name"] + "-r1"]

    # A further retry while r1 is running starts nothing new.
    assert create()[0] == 202
    assert len(executions(env, "PROVISION_STATE_MACHINE_ARN")) == 2


def test_delete_retry_restarts_a_failed_delete(env):
    create()
    set_status(env, "acme-corp", "ACTIVE")
    assert call("DELETE", tenant_path(), "acme-corp")[0] == 202
    (run,) = executions(env, "DELETE_STATE_MACHINE_ARN")
    stop(env, "DELETE_STATE_MACHINE_ARN", run["name"])

    assert call("DELETE", tenant_path(), "acme-corp")[0] == 202
    names = sorted(e["name"] for e in executions(env, "DELETE_STATE_MACHINE_ARN"))
    assert names == [run["name"], run["name"] + "-r1"]


def test_running_or_succeeded_execution_is_not_restarted(env, monkeypatch):
    create()
    real = env["sfn"].describe_execution
    monkeypatch.setattr(
        env["sfn"], "describe_execution", lambda **kw: {**real(**kw), "status": "SUCCEEDED"}
    )
    assert create()[0] == 202
    assert len(executions(env, "PROVISION_STATE_MACHINE_ARN")) == 1


def test_gives_up_after_max_failed_attempts(env, monkeypatch):
    create()
    for attempt in range(1, handler.MAX_WORKFLOW_ATTEMPTS):
        runs = {e["name"]: e for e in executions(env, "PROVISION_STATE_MACHINE_ARN")}
        for name, run in runs.items():
            if run["status"] == "RUNNING":
                stop(env, "PROVISION_STATE_MACHINE_ARN", name)
        assert create()[0] == 202
    for run in executions(env, "PROVISION_STATE_MACHINE_ARN"):
        if run["status"] == "RUNNING":
            stop(env, "PROVISION_STATE_MACHINE_ARN", run["name"])
    status, body = create()
    assert status == 500 and body["error"]["code"] == "WORKFLOW_FAILED"
    assert len(executions(env, "PROVISION_STATE_MACHINE_ARN")) == handler.MAX_WORKFLOW_ATTEMPTS


def test_execution_names_fit_step_functions_limit():
    tid = "a" * 40
    base = f"provision-{tid}-{handler._compact('2026-12-01T18:02:00Z')}"
    assert len(f"{base}-r{handler.MAX_WORKFLOW_ATTEMPTS - 1}") <= 80
