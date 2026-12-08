"""CP-04 tenant API Lambda: route behaviour against moto (DynamoDB + Step Functions).

No AWS account needed. The tables are created with the same keys as CP-02 / CP-03.
"""

import base64
import json

import boto3
import pytest
from lambdas.tenant_api import handler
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
        for name in (TENANTS, PLACEMENT):
            ddb.create_table(
                TableName=name,
                KeySchema=[{"AttributeName": "tenant_id", "KeyType": "HASH"}],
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
        monkeypatch.setattr(handler, "aws", handler.Aws(dynamodb=ddb, sfn=sfn))
        yield {"ddb": ddb, "sfn": sfn}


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
    assert set(handler.TRANSITIONS) == set(contract.STATUSES)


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


def test_get_invalid_id_is_400(env):
    status, body = call("GET", tenant_path(), "NOPE!")
    assert status == 400 and body["error"]["code"] == "INVALID_REQUEST"


def test_list_is_sorted_with_placement(env):
    for tid in ("zeta-co", "acme-corp", "mid-co"):
        create(tid)
    env["ddb"].Table(PLACEMENT).put_item(Item={"tenant_id": "mid-co", "owner_task": "w-2"})
    status, body = call("GET", "/v1/admin/tenants")
    assert status == 200
    assert [t["tenant_id"] for t in body["tenants"]] == ["acme-corp", "mid-co", "zeta-co"]
    assert [t["owner_task"] for t in body["tenants"]] == [None, "w-2", None]


def test_list_empty(env):
    assert call("GET", "/v1/admin/tenants") == (200, {"tenants": []})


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
