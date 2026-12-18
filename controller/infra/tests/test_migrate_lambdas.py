"""CP-11 step Lambdas, against moto S3 and DynamoDB: plan (upload, tenant selection, waves) and
evaluate (failure threshold, schema_ver). The whole workflow runs in test_migration_workflow.py."""

import re
from pathlib import Path

import boto3
import pytest
from lambdas.migrate import evaluate, plan
from moto import mock_aws

import control_plane.migration_workflow as workflow

REGION = "us-east-2"
BUCKET = "mtdb-tenant-data-test"
TABLE = "mtdb-dev-tenants"
REPO = Path(__file__).resolve().parents[3]


def test_constants_match_the_worker():
    layout = (REPO / "worker-cluster/infra/worker_cluster/storage_layout.py").read_text()
    (prefix,) = re.findall(r'^MIGRATIONS_PREFIX = "([^"]+)"', layout, re.MULTILINE)
    assert plan.MIGRATIONS_PREFIX == prefix == workflow.MIGRATIONS_PREFIX
    worker = (REPO / "worker-cluster/service/app/migrations.py").read_text()
    (limit,) = re.findall(r"^MAX_SQL_BYTES = (.+)$", worker, re.MULTILINE)
    assert limit.replace(" ", "") == "1024*1024" and plan.MAX_SQL_BYTES == 1024 * 1024
    assert 'FAILURE_ERROR = "MigrationFailed"' in worker


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("TENANTS_TABLE_NAME", TABLE)
    monkeypatch.setenv("TENANT_BUCKET_NAME", BUCKET)
    with mock_aws():
        s3 = boto3.client("s3", region_name=REGION)
        ddb = boto3.client("dynamodb", region_name=REGION)
        monkeypatch.setattr(plan, "s3", s3)
        monkeypatch.setattr(plan, "ddb", ddb)
        monkeypatch.setattr(evaluate, "ddb", ddb)
        s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
        ddb.create_table(
            TableName=TABLE,
            KeySchema=[{"AttributeName": "tenant_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"},
                                  {"AttributeName": "status", "AttributeType": "S"}],
            GlobalSecondaryIndexes=[{
                "IndexName": "ByStatus",
                "KeySchema": [{"AttributeName": "status", "KeyType": "HASH"},
                              {"AttributeName": "tenant_id", "KeyType": "RANGE"}],
                "Projection": {"ProjectionType": "ALL"},
            }],
            BillingMode="PAY_PER_REQUEST",
        )
        table = boto3.resource("dynamodb", region_name=REGION).Table(TABLE)
        yield {"s3": s3, "table": table}


def _tenant(aws, tenant_id, status="ACTIVE", schema_ver=0):
    aws["table"].put_item(Item={"tenant_id": tenant_id, "status": status,
                                "schema_ver": schema_ver})


def _ver(aws, tenant_id):
    return int(aws["table"].get_item(Key={"tenant_id": tenant_id})["Item"]["schema_ver"])


# ---- plan ---------------------------------------------------------------------------------


def test_plan_picks_tenants_one_version_behind(aws):
    _tenant(aws, "acme")
    _tenant(aws, "paused", status="SUSPENDED")
    _tenant(aws, "done", schema_ver=2)
    _tenant(aws, "behind", schema_ver=-1)
    _tenant(aws, "leaving", status="DELETING")
    _tenant(aws, "new-one", status="PROVISIONING")
    _tenant(aws, "already", schema_ver=1)

    out = plan.lambda_handler({"version": 1, "sql": "select 1"})

    assert out["tenant_count"] == 2
    assert [w["tenants"] for w in out["waves"]] == [["acme"], ["paused"]]
    assert {s["tenant_id"]: s["reason"] for s in out["skipped"]} == {
        "already": "already_at_version",
        "done": "already_at_version",
        "behind": "version_gap",
    }
    assert out["uploaded"] is True


def test_named_tenants_report_missing_and_unmigratable(aws):
    _tenant(aws, "acme")
    _tenant(aws, "leaving", status="DELETING")
    plan.lambda_handler({"version": 1, "sql": "select 1"})

    out = plan.lambda_handler({"version": 1, "tenants": ["acme", "leaving", "ghost"]})

    assert [w["tenants"] for w in out["waves"]] == [["acme"]]
    assert {s["tenant_id"]: s["reason"] for s in out["skipped"]} == {
        "ghost": "not_found",
        "leaving": "status_not_migratable",
    }


def test_waves_canary_and_thresholds():
    ids = [f"t-{i:02d}" for i in range(9)]
    waves = plan.plan_waves(ids, canary=["t-05", "nope"], canary_count=1, wave_size=4,
                            failure_threshold_pct=50)
    assert [(w["wave"], w["canary"], w["tenants"], w["max_failures"]) for w in waves] == [
        (0, True, ["t-05"], 0),
        (1, False, ["t-00", "t-01", "t-02", "t-03"], 2),
        (2, False, ["t-04", "t-06", "t-07", "t-08"], 2),
    ]
    no_canary = plan.plan_waves(ids[:3], canary=None, canary_count=0, wave_size=10,
                                failure_threshold_pct=0)
    assert [(w["canary"], w["max_failures"]) for w in no_canary] == [(False, 0)]


def test_same_sql_twice_is_fine_different_sql_is_refused(aws):
    assert plan.ensure_sql(BUCKET, 2, "alter table t add c") is True
    assert plan.ensure_sql(BUCKET, 2, "alter table t add c") is False
    assert plan.ensure_sql(BUCKET, 2, None) is False
    with pytest.raises(plan.MigrationConflict):
        plan.ensure_sql(BUCKET, 2, "drop table t")
    with pytest.raises(plan.MigrationNotFound):
        plan.ensure_sql(BUCKET, 3, None)


@pytest.mark.parametrize("event", [
    {},
    {"version": 0},
    {"version": "2"},
    {"version": True},
    {"version": 1, "sql": "  "},
    {"version": 1, "wave_size": 41},
    {"version": 1, "failure_threshold_pct": 101},
    {"version": 1, "tenants": []},
    {"version": 1, "tenants": ["Bad Id"]},
    {"version": 1, "sql": "x" * (plan.MAX_SQL_BYTES + 1)},
])
def test_invalid_input_is_refused(event):
    with pytest.raises(plan.InvalidInput):
        plan.parse(event)


# ---- evaluate -----------------------------------------------------------------------------


def _wave(tenants, max_failures=0, canary=False):
    return {"wave": 1, "canary": canary, "tenants": tenants, "max_failures": max_failures}


def test_evaluate_records_schema_ver_forward_only(aws):
    _tenant(aws, "acme", schema_ver=0)  # the worker's copy was lost
    _tenant(aws, "globex", schema_ver=3)  # the worker's copy is there (and newer)
    out = evaluate.lambda_handler({
        "version": 3,
        "wave": _wave(["acme", "globex"]),
        "results": [{"tenant_id": "acme", "ok": True, "schema_ver": 3},
                    {"tenant_id": "globex", "ok": True, "schema_ver": 3}],
    })
    assert out["migrated"] == ["acme", "globex"] and out["halt"] is False
    assert (_ver(aws, "acme"), _ver(aws, "globex")) == (3, 3)


def test_evaluate_counts_failures_against_the_threshold(aws):
    _tenant(aws, "acme")
    results = [
        {"tenant_id": "acme", "ok": True, "schema_ver": 1},
        {"tenant_id": "bad", "ok": False, "error": "MigrationFailed", "cause": "syntax"},
        {"tenant_id": "slow", "ok": True, "schema_ver": 0},
        {"tenant_id": "gone", "ok": True, "schema_ver": 1},
    ]
    tenants = ["acme", "bad", "slow", "gone", "lost"]

    out = evaluate.lambda_handler({"version": 1, "wave": _wave(tenants, 4), "results": results})
    assert out["halt"] is False
    assert {f["tenant_id"]: f["error"] for f in out["failed"]} == {
        "bad": "MigrationFailed",
        "slow": "SchemaVersionBehind",
        "gone": "TenantRowMissing",
        "lost": "NoResult",
    }

    out = evaluate.lambda_handler({"version": 1, "wave": _wave(tenants, 3), "results": results})
    assert out["halt"] is True
    assert out["summary"].startswith("wave 1: 1/5 migrated to v1, 4 failed (max 3): ")
    assert out["summary"].endswith("Rollout halted.")


def test_one_failed_canary_halts(aws):
    out = evaluate.lambda_handler({
        "version": 1,
        "wave": _wave(["acme"], 0, canary=True),
        "results": [{"tenant_id": "acme", "ok": False, "error": "States.Timeout"}],
    })
    assert out["halt"] is True and out["summary"].startswith("canary wave: 0/1")


def test_evaluate_rejects_bad_input():
    with pytest.raises(evaluate.InvalidInput):
        evaluate.lambda_handler({"version": 1, "wave": {}})


# ---- review fixes: racing uploads, a canary list that matches nobody ---------------------


def test_racing_upload_of_different_sql_is_refused(aws, monkeypatch):
    """Both runs saw no key; the other run's conditional write lands first."""
    monkeypatch.setattr(plan, "_existing_sql", _first_none_then_real())
    aws["s3"].put_object(Bucket=BUCKET, Key="migrations/v4/up.sql", Body=b"drop table t")
    with pytest.raises(plan.MigrationConflict):
        plan.ensure_sql(BUCKET, 4, "alter table t add c")
    # The winner's SQL is untouched.
    body = aws["s3"].get_object(Bucket=BUCKET, Key="migrations/v4/up.sql")["Body"].read()
    assert body == b"drop table t"


def test_racing_upload_of_the_same_sql_goes_on(aws, monkeypatch):
    monkeypatch.setattr(plan, "_existing_sql", _first_none_then_real())
    aws["s3"].put_object(Bucket=BUCKET, Key="migrations/v4/up.sql", Body=b"alter table t add c")
    assert plan.ensure_sql(BUCKET, 4, "alter table t add c") is False


def test_upload_still_in_flight_is_retried(aws, monkeypatch):
    from botocore.exceptions import ClientError

    class Racing:
        def get_object(self, **_kw):
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")

        def put_object(self, **kw):
            assert kw["IfNoneMatch"] == "*"
            raise ClientError({"Error": {"Code": "ConditionalRequestConflict"}}, "PutObject")

    monkeypatch.setattr(plan, "s3", Racing())
    with pytest.raises(plan.UploadInProgress):
        plan.ensure_sql(BUCKET, 4, "alter table t add c")


def _first_none_then_real():
    real = plan._existing_sql
    calls = []

    def fake(bucket, key):
        calls.append(key)
        return None if len(calls) == 1 else real(bucket, key)

    return fake


def test_canary_list_matching_no_eligible_tenant_is_refused(aws):
    _tenant(aws, "acme")
    _tenant(aws, "globex")
    _tenant(aws, "leaving", status="DELETING")
    with pytest.raises(plan.CanaryNotEligible):
        plan.lambda_handler({"version": 1, "sql": "select 1", "canary": ["acmee", "leaving"]})


def test_canary_list_with_nothing_to_migrate_is_fine():
    assert plan.plan_waves([], canary=["acme"], canary_count=1, wave_size=10,
                           failure_threshold_pct=0) == []
