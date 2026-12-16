"""CP-13 owner check Lambda: moto DynamoDB (tenants table with its ByStatus index, placement
table). Counts ACTIVE / SUSPENDED tenants without a live lease and emits one EMF line."""

import json

import boto3
import pytest
from lambdas.placement import fleet, owner_check
from moto import mock_aws

import control_plane.tenants_table as tenants_contract
from control_plane import observability

REGION = "us-east-2"
PLACEMENT = "mtdb-dev-placement"
TENANTS = "mtdb-dev-tenants"
NOW = 1_800_000_000_000
A = "10.0.0.1:8080"


def test_names_match_the_table_and_the_alarm():
    assert owner_check.STATUS_INDEX_NAME == tenants_contract.STATUS_INDEX_NAME
    assert owner_check.NAMESPACE == observability.CONTROL_PLANE_NAMESPACE
    assert owner_check.METRIC_NAME == observability.UNOWNED_TENANTS_METRIC


@pytest.fixture
def tables(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("PLACEMENT_TABLE_NAME", PLACEMENT)
    monkeypatch.setenv("TENANTS_TABLE_NAME", TENANTS)
    monkeypatch.setattr(fleet, "now_ms", lambda: NOW)
    lines: list[dict] = []
    monkeypatch.setattr(owner_check, "_write", lambda line: lines.append(json.loads(line)))
    with mock_aws():
        client = boto3.client("dynamodb", region_name=REGION)
        key = [{"AttributeName": "tenant_id", "KeyType": "HASH"}]
        client.create_table(
            TableName=PLACEMENT,
            KeySchema=key,
            AttributeDefinitions=[{"AttributeName": "tenant_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        client.create_table(
            TableName=TENANTS,
            KeySchema=key,
            AttributeDefinitions=[
                {"AttributeName": "tenant_id", "AttributeType": "S"},
                {"AttributeName": "status", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[{
                "IndexName": tenants_contract.STATUS_INDEX_NAME,
                "KeySchema": [
                    {"AttributeName": "status", "KeyType": "HASH"},
                    {"AttributeName": "tenant_id", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }],
            BillingMode="PAY_PER_REQUEST",
        )
        monkeypatch.setattr(fleet, "aws", fleet.Aws(dynamodb=client, ecs=None))
        yield client, lines


def _tenant(client, tenant, status="ACTIVE", *, placement=True, epoch=2, until=None):
    client.put_item(TableName=TENANTS,
                    Item={"tenant_id": {"S": tenant}, "status": {"S": status}})
    if not placement:
        return
    item = {"tenant_id": {"S": tenant}}
    if epoch is not None:
        item["epoch"] = {"N": str(epoch)}
    if until is not None:
        item.update({"owner_task": {"S": "task-1"}, "owner_addr": {"S": A},
                     "lease_until": {"N": str(until)}})
    client.put_item(TableName=PLACEMENT, Item=item)


def test_counts_tenants_that_need_an_owner_and_have_none(tables):
    client, lines = tables
    _tenant(client, "t-live", until=NOW + 10_000)
    _tenant(client, "t-expired", until=NOW - 1)
    _tenant(client, "t-released")  # epoch kept, owner removed
    _tenant(client, "t-no-item", placement=False)
    _tenant(client, "t-never-acquired", epoch=None)
    _tenant(client, "t-suspended-expired", "SUSPENDED", until=NOW - 1)
    _tenant(client, "t-suspended-live", "SUSPENDED", until=NOW + 10_000)

    out = owner_check.lambda_handler({})

    unowned = ["t-expired", "t-never-acquired", "t-no-item", "t-released",
               "t-suspended-expired"]
    assert out == {"checked": 7, "unowned": unowned, "count": 5}
    (line,) = lines
    assert line["UnownedTenants"] == 5
    assert line["unowned"] == unowned
    (directive,) = line["_aws"]["CloudWatchMetrics"]
    assert directive == {
        "Namespace": "mtdb/control-plane",
        "Dimensions": [[]],
        "Metrics": [{"Name": "UnownedTenants", "Unit": "Count"}],
    }


def test_lease_ending_exactly_now_is_still_live(tables):
    client, _ = tables
    _tenant(client, "t-edge", until=NOW)
    assert owner_check.lambda_handler({})["count"] == 0


@pytest.mark.parametrize("status", ["PROVISIONING", "DELETING", "DELETED"])
def test_tenants_owned_by_their_workflows_or_gone_are_not_counted(tables, status):
    client, lines = tables
    _tenant(client, "t-other", status, until=None)
    assert owner_check.lambda_handler({}) == {"checked": 0, "unowned": [], "count": 0}
    assert lines[0]["UnownedTenants"] == 0


def test_no_tenants_still_reports_zero(tables):
    _, lines = tables
    assert owner_check.lambda_handler({})["count"] == 0
    # A zero datapoint every minute: missing data is what the alarm treats as broken.
    assert len(lines) == 1 and lines[0]["UnownedTenants"] == 0


def test_log_line_lists_at_most_max_ids_but_counts_all(tables, monkeypatch):
    client, lines = tables
    monkeypatch.setattr(owner_check, "MAX_IDS_LOGGED", 2)
    for i in range(3):
        _tenant(client, f"t-{i}", placement=False)
    out = owner_check.lambda_handler({})
    assert out["count"] == 3
    assert lines[0]["UnownedTenants"] == 3
    assert lines[0]["unowned"] == ["t-0", "t-1"]


def test_pages_through_the_status_index(tables, monkeypatch):
    client, _ = tables
    for i in range(5):
        _tenant(client, f"t-{i}", until=NOW - 1)
    real_query = client.query

    def small_pages(**kwargs):
        return real_query(Limit=2, **kwargs)

    monkeypatch.setattr(client, "query", small_pages)
    assert owner_check.lambda_handler({})["count"] == 5
