"""Lease protocol tests against an in-memory DynamoDB (moto). Fixtures are in conftest.py."""

import pytest

from app.placement import LeaseConflict, LeaseLost, PlacementClient, PlacementConfig

REGION = "us-east-2"
LEASE_SECONDS = 30
LEASE_MS = LEASE_SECONDS * 1000


def test_first_acquire_starts_at_epoch_1(placement, clock):
    lease = placement.acquire("acme", "task-a", LEASE_SECONDS)
    assert lease.owner_task == "task-a"
    assert lease.epoch == 1
    assert lease.lease_until_ms == clock.now_ms + LEASE_MS
    assert placement.holds(lease)


def test_cannot_acquire_while_another_task_holds_a_valid_lease(placement):
    placement.acquire("acme", "task-a", LEASE_SECONDS)
    with pytest.raises(LeaseConflict):
        placement.acquire("acme", "task-b", LEASE_SECONDS)


def test_takeover_after_expiry_bumps_epoch_and_fences_old_owner(placement, clock):
    old = placement.acquire("acme", "task-a", LEASE_SECONDS)
    clock.advance(LEASE_MS + 1)

    new = placement.acquire("acme", "task-b", LEASE_SECONDS)
    assert new.epoch == old.epoch + 1
    assert placement.holds(new)
    assert not placement.holds(old)
    with pytest.raises(LeaseLost):
        placement.renew(old, LEASE_SECONDS)
    with pytest.raises(LeaseLost):
        placement.release(old)


def test_renew_extends_lease_without_changing_epoch(placement, clock):
    lease = placement.acquire("acme", "task-a", LEASE_SECONDS)
    clock.advance(LEASE_MS - 1)

    renewed = placement.renew(lease, LEASE_SECONDS)
    assert renewed.epoch == lease.epoch
    assert renewed.lease_until_ms == clock.now_ms + LEASE_MS

    clock.advance(LEASE_MS - 1)
    assert placement.holds(renewed)


def test_expired_lease_cannot_be_renewed(placement, clock):
    lease = placement.acquire("acme", "task-a", LEASE_SECONDS)
    clock.advance(LEASE_MS + 1)
    assert not placement.holds(lease)
    with pytest.raises(LeaseLost):
        placement.renew(lease, LEASE_SECONDS)


def test_release_frees_tenant_but_keeps_epoch(placement):
    lease = placement.acquire("acme", "task-a", LEASE_SECONDS)
    placement.release(lease)
    assert placement.get("acme") is None

    # Next owner gets a higher epoch, never a reused one.
    again = placement.acquire("acme", "task-b", LEASE_SECONDS)
    assert again.epoch == lease.epoch + 1


def test_acquire_records_owner_address(placement):
    lease = placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr="10.0.0.5:8080")
    assert lease.owner_addr == "10.0.0.5:8080"
    assert placement.get("acme").owner_addr == "10.0.0.5:8080"


def test_takeover_without_address_clears_old_owners(placement, clock):
    placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr="10.0.0.5:8080")
    clock.advance(LEASE_MS + 1)
    placement.acquire("acme", "task-b", LEASE_SECONDS)
    # The router must never be sent to task-a's address for task-b's lease.
    assert placement.get("acme").owner_addr is None


def test_renew_keeps_address_and_release_removes_it(placement, ddb):
    lease = placement.acquire("acme", "task-a", LEASE_SECONDS, owner_addr="10.0.0.5:8080")
    assert placement.renew(lease, LEASE_SECONDS).owner_addr == "10.0.0.5:8080"
    placement.release(placement.get("acme"))
    item = ddb.get_item(TableName="placement", Key={"tenant_id": {"S": "acme"}})["Item"]
    assert "owner_addr" not in item


def test_tenants_are_independent(placement):
    a = placement.acquire("acme", "task-a", LEASE_SECONDS)
    b = placement.acquire("globex", "task-b", LEASE_SECONDS)
    assert (a.epoch, b.epoch) == (1, 1)


def test_attribute_names_come_from_config(ddb, clock):
    # Simulates pointing at a real table whose attributes are named differently.
    config = PlacementConfig(
        table_name="cp-placement",
        region=REGION,
        key_attr="tenantId",
        owner_attr="ownerTask",
        epoch_attr="ownerEpoch",
        lease_attr="leaseUntilMs",
    )
    ddb.create_table(
        TableName=config.table_name,
        KeySchema=[{"AttributeName": config.key_attr, "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": config.key_attr, "AttributeType": "S"}],
        BillingMode="PAY_PER_REQUEST",
    )
    client = PlacementClient(config, dynamodb_client=ddb, clock_ms=clock)

    lease = client.acquire("acme", "task-a", LEASE_SECONDS)
    item = ddb.get_item(TableName="cp-placement", Key={"tenantId": {"S": "acme"}})["Item"]
    assert item["ownerTask"] == {"S": "task-a"}
    assert item["ownerEpoch"] == {"N": "1"}
    assert int(item["leaseUntilMs"]["N"]) == lease.lease_until_ms


def test_config_from_env(monkeypatch):
    monkeypatch.setenv("PLACEMENT_TABLE_NAME", "cp-placement")
    monkeypatch.setenv("PLACEMENT_TABLE_REGION", "us-west-2")
    monkeypatch.setenv("PLACEMENT_EPOCH_ATTR", "ownerEpoch")
    config = PlacementConfig.from_env()
    assert config.table_name == "cp-placement"
    assert config.region == "us-west-2"
    assert config.epoch_attr == "ownerEpoch"
    assert config.key_attr == "tenant_id"


def test_config_requires_table_name(monkeypatch):
    monkeypatch.delenv("PLACEMENT_TABLE_NAME", raising=False)
    with pytest.raises(RuntimeError):
        PlacementConfig.from_env()


# ---- acquire_at (CL-06 adopt): acquire only at the expected epoch ----------------------------

from botocore.exceptions import ClientError  # noqa: E402

from app.placement import EpochMismatch  # noqa: E402


def test_acquire_at_matching_epoch_bumps_it(placement, clock):
    first = placement.acquire("acme", "task-a", 30)
    placement.release(first)
    lease = placement.acquire_at("acme", "task-b", first.epoch, 30, owner_addr="10.0.0.9:8080")
    assert (lease.owner_task, lease.epoch, lease.owner_addr) == ("task-b", first.epoch + 1, "10.0.0.9:8080")


def test_acquire_at_expired_lease(placement, clock):
    first = placement.acquire("acme", "task-a", 30)
    clock.advance(30_001)
    assert placement.acquire_at("acme", "task-b", first.epoch, 30).epoch == first.epoch + 1


def test_acquire_at_refuses_a_live_lease(placement):
    first = placement.acquire("acme", "task-a", 30)
    with pytest.raises(LeaseConflict):
        placement.acquire_at("acme", "task-b", first.epoch, 30)


def test_acquire_at_refuses_a_free_lease_at_another_epoch(placement):
    """Another task acquired and released after the controller read the epoch: restoring the
    older generation would drop everything written under the newer one."""
    first = placement.acquire("acme", "task-a", 30)
    placement.release(first)
    second = placement.acquire("acme", "task-c", 30)
    placement.release(second)

    with pytest.raises(EpochMismatch) as caught:
        placement.acquire_at("acme", "task-b", first.epoch, 30)
    assert caught.value.current == second.epoch
    assert placement.get("acme") is None  # nothing taken


def test_acquire_at_unknown_tenant_is_a_mismatch_at_zero(placement):
    with pytest.raises(EpochMismatch) as caught:
        placement.acquire_at("ghost", "task-b", 3, 30)
    assert caught.value.current == 0


def test_acquire_at_reads_the_item_when_the_failure_has_none(placement, monkeypatch):
    """ReturnValuesOnConditionCheckFailure isn't honoured everywhere (e.g. DynamoDB Local)."""
    first = placement.acquire("acme", "task-a", 30)
    placement.release(first)
    placement.release(placement.acquire("acme", "task-c", 30))
    real = placement._ddb.update_item

    def strip_item(**kwargs):
        try:
            return real(**kwargs)
        except ClientError as exc:
            exc.response.pop("Item", None)
            raise

    monkeypatch.setattr(placement._ddb, "update_item", strip_item)
    with pytest.raises(EpochMismatch) as caught:
        placement.acquire_at("acme", "task-b", first.epoch, 30)
    assert caught.value.current == first.epoch + 1
