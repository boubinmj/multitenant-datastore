"""CL-11: migrations from migrations-q, applied in one transaction, schema_ver bumped, result
reported to Step Functions. S3, SQS and DynamoDB are moto's; Step Functions is a fake that
records the callbacks."""

import json
import sqlite3
import threading
import time

import boto3
import pytest
from botocore.exceptions import ClientError

from app import main
from app.migrations import (
    ALREADY_APPLIED,
    APPLIED,
    FAILURE_ERROR,
    BadJob,
    Callbacks,
    MigrationConsumer,
    MigrationInterrupted,
    MigrationJob,
    MigrationRejected,
    MigrationSource,
    Transient,
    apply_migration,
)

BUCKET = "tenant-bucket"
REGION = "us-east-2"
TOKEN = "token-123"


# ---- fakes and fixtures ---------------------------------------------------------------------


class FakeStepFunctions:
    """Records callbacks. `state`: "alive", "dead" (the workflow stopped waiting) or "down"."""

    def __init__(self):
        self.calls: list[tuple[str, dict]] = []
        self.state = "alive"

    def _record(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if self.state == "dead":
            raise ClientError({"Error": {"Code": "TaskTimedOut", "Message": "x"}}, name)
        if self.state == "down":
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "x"}}, name)
        return {}

    def send_task_heartbeat(self, **kw):
        return self._record("heartbeat", **kw)

    def send_task_success(self, **kw):
        return self._record("success", **kw)

    def send_task_failure(self, **kw):
        return self._record("failure", **kw)

    def names(self):
        return [name for name, _ in self.calls]


@pytest.fixture
def s3(ddb):
    client = boto3.client("s3", region_name=REGION)
    client.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    return client


@pytest.fixture
def sfn():
    return FakeStepFunctions()


@pytest.fixture
def migrations(client, monkeypatch, s3, sfn):
    monkeypatch.setattr(main, "_migration_source", MigrationSource(s3, BUCKET))
    monkeypatch.setattr(main, "_callbacks", Callbacks(sfn))
    monkeypatch.setattr(main, "_replicator", None)

    def upload(version, sql):
        key = f"migrations/v{version}/up.sql"
        s3.put_object(Bucket=BUCKET, Key=key, Body=sql.encode())
        return key

    return upload


@pytest.fixture
def acme(client, provision, ddb, catalog):
    """A provisioned ACTIVE tenant with schema_ver 0, as CP-04 creates it."""
    assert provision("acme").status_code == 201
    ddb.update_item(
        TableName=catalog.config.table_name,
        Key={"tenant_id": {"S": "acme"}},
        UpdateExpression="SET schema_ver = :z",
        ExpressionAttributeValues={":z": {"N": "0"}},
    )
    return "acme"


def migrate(client, version, token=TOKEN, tenant="acme", sql_key=None):
    body = {"version": version, "sql_key": sql_key or f"migrations/v{version}/up.sql"}
    if token:
        body["task_token"] = token
    return client.post(f"/tenants/{tenant}/migrate", json=body)


def schema_ver(ddb, tenant="acme"):
    item = ddb.get_item(TableName="tenants", Key={"tenant_id": {"S": tenant}})["Item"]
    return int(item["schema_ver"]["N"])


def file_version(tmp_path, tenant="acme"):
    conn = sqlite3.connect(tmp_path / f"{tenant}.db")
    try:
        return conn.execute("PRAGMA user_version").fetchone()[0]
    finally:
        conn.close()


def tables(path):
    conn = sqlite3.connect(path)
    try:
        return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        conn.close()


V1 = "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT);\nINSERT INTO users VALUES (1, 'a');"


# ---- apply_migration: one transaction ---------------------------------------------------------


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "t.db"
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.close()
    return path


def apply(db, version, sql, **kw):
    kw.setdefault("timeout_seconds", 5)
    kw.setdefault("max_db_bytes", 100 * 1024 * 1024)
    return apply_migration(db, version, sql, **kw)


def test_applies_script_and_sets_version_together(db):
    result = apply(db, 1, V1)
    assert (result.outcome, result.schema_ver) == (APPLIED, 1)
    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 1
    assert conn.execute("SELECT name FROM users").fetchall() == [("a",)]


def test_second_apply_is_a_no_op(db):
    apply(db, 1, V1)
    result = apply(db, 1, V1)  # would fail on CREATE TABLE if it ran again
    assert (result.outcome, result.schema_ver) == (ALREADY_APPLIED, 1)


def test_older_version_than_the_file_is_already_applied(db):
    apply(db, 1, V1)
    apply(db, 2, "ALTER TABLE users ADD COLUMN email TEXT;")
    assert apply(db, 1, V1).schema_ver == 2


def test_never_skips_a_version(db):
    with pytest.raises(MigrationRejected, match="needs 1 first"):
        apply(db, 2, "CREATE TABLE x (a);")
    assert "x" not in tables(db)


def test_failure_halfway_rolls_back_everything(db):
    sql = "CREATE TABLE a (x);\nINSERT INTO a VALUES (1);\nINSERT INTO missing VALUES (1);"
    with pytest.raises(MigrationRejected, match="no such table: missing"):
        apply(db, 1, sql)
    assert "a" not in tables(db)
    assert sqlite3.connect(db).execute("PRAGMA user_version").fetchone()[0] == 0


@pytest.mark.parametrize("control", ["COMMIT;", "BEGIN;", "ROLLBACK;", "END;"])
def test_script_cannot_end_the_transaction(db, control):
    with pytest.raises(MigrationRejected):
        apply(db, 1, f"CREATE TABLE a (x);\n{control}\nCREATE TABLE b (x);")
    assert tables(db) == set()


def test_savepoints_are_allowed(db):
    apply(db, 1, "SAVEPOINT s; CREATE TABLE a (x); RELEASE s;")
    assert "a" in tables(db)


def test_script_cannot_set_the_version(db):
    with pytest.raises(MigrationRejected):
        apply(db, 1, "CREATE TABLE a (x); PRAGMA user_version = 99;")
    assert sqlite3.connect(db).execute("PRAGMA user_version").fetchone()[0] == 0


@pytest.mark.parametrize(
    "sql",
    ["ATTACH DATABASE '/tmp/x.db' AS x;", "SELECT load_extension('x');", "PRAGMA writable_schema = 1;"],
)
def test_unsafe_statements_denied(db, sql):
    with pytest.raises(MigrationRejected):
        apply(db, 1, sql)


BIG = (
    "CREATE TABLE big (x);\n"
    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n LIMIT 5000000)\n"
    "INSERT INTO big SELECT randomblob(100) FROM n;"
)


def test_timeout_rolls_back(db):
    with pytest.raises(MigrationRejected, match="ran over"):
        apply(db, 1, BIG, timeout_seconds=0.05)
    assert "big" not in tables(db)


def test_size_limit(db):
    with pytest.raises(MigrationRejected, match="exceed"):
        apply(db, 1, BIG, max_db_bytes=1024 * 1024)


def test_stop_request_rolls_back_as_retryable(db):
    with pytest.raises(MigrationInterrupted):
        apply(db, 1, BIG, should_stop=lambda: True)
    assert "big" not in tables(db)


# ---- messages ------------------------------------------------------------------------------


def test_parse_message():
    body = json.dumps({"tenant_id": "acme", "version": 3, "sql_key": "migrations/v3/up.sql",
                       "task_token": "t", "requested_at": "2026-12-16T05:00:00Z", "extra": 1})
    assert MigrationJob.parse(body) == MigrationJob("acme", 3, "migrations/v3/up.sql", "t")


def test_token_is_optional():
    job = MigrationJob.parse({"tenant_id": "acme", "version": 1, "sql_key": "migrations/v1/up.sql"})
    assert job.task_token is None


@pytest.mark.parametrize(
    "body",
    [
        "not json",
        "[1]",
        {"version": 1, "sql_key": "migrations/v1/up.sql"},
        {"tenant_id": "../etc", "version": 1, "sql_key": "migrations/v1/up.sql"},
        {"tenant_id": "acme", "version": 0, "sql_key": "migrations/v1/up.sql"},
        {"tenant_id": "acme", "version": True, "sql_key": "migrations/v1/up.sql"},
        {"tenant_id": "acme", "version": "1", "sql_key": "migrations/v1/up.sql"},
        {"tenant_id": "acme", "version": 1, "sql_key": "tenants/acme/gen-1/x"},
        {"tenant_id": "acme", "version": 1, "sql_key": "migrations/../tenants/x"},
    ],
)
def test_invalid_messages(body):
    with pytest.raises(BadJob):
        MigrationJob.parse(body if isinstance(body, str) else json.dumps(body))


# ---- POST /tenants/{id}/migrate on the owner ------------------------------------------------


def test_applies_bumps_schema_ver_and_reports_success(client, acme, migrations, sfn, ddb, tmp_path):
    migrations(1, V1)

    resp = migrate(client, 1)

    assert resp.status_code == 200
    assert resp.json() == {"tenant_id": "acme", "version": 1, "outcome": "applied", "schema_ver": 1}
    assert file_version(tmp_path) == 1
    assert schema_ver(ddb) == 1
    # Heartbeat first (is anyone still waiting?), then the result.
    assert sfn.names() == ["heartbeat", "success"]
    success = sfn.calls[1][1]
    assert success["taskToken"] == TOKEN
    assert json.loads(success["output"]) == {"tenant_id": "acme", "schema_ver": 1}
    # And the tenant's statements see the new schema.
    rows = client.post("/tenants/acme/execute", json={"sql": "SELECT name FROM users"}).json()
    assert rows["rows"] == [["a"]]


def test_redelivery_reports_success_again_without_reapplying(client, acme, migrations, sfn, ddb):
    migrations(1, V1)
    migrate(client, 1)
    sfn.calls.clear()

    resp = migrate(client, 1)

    assert resp.json()["outcome"] == "already_applied"
    assert sfn.names() == ["heartbeat", "success"]
    assert schema_ver(ddb) == 1


def test_bad_sql_reports_failure_and_changes_nothing(client, acme, migrations, sfn, ddb, tmp_path):
    migrations(1, "CREATE TABLE a (x);\nTHIS IS NOT SQL;")

    resp = migrate(client, 1)

    assert resp.status_code == 200  # done for good: delete the message
    assert resp.json()["outcome"] == "failed"
    [_, (name, failure)] = sfn.calls
    assert name == "failure" and failure["error"] == FAILURE_ERROR
    assert "syntax error" in failure["cause"]
    assert file_version(tmp_path) == 0 and schema_ver(ddb) == 0


def test_version_gap_is_reported(client, acme, migrations, sfn):
    migrations(2, "CREATE TABLE a (x);")
    assert migrate(client, 2).json()["outcome"] == "failed"
    assert "needs 1 first" in sfn.calls[-1][1]["cause"]


def test_missing_sql_file_is_reported(client, acme, migrations, sfn):
    assert migrate(client, 1).json()["outcome"] == "failed"
    assert "does not exist" in sfn.calls[-1][1]["cause"]


def test_dead_token_applies_nothing(client, acme, migrations, sfn, ddb, tmp_path):
    migrations(1, V1)
    sfn.state = "dead"

    resp = migrate(client, 1)

    assert resp.json()["outcome"] == "abandoned"
    assert sfn.names() == ["heartbeat"]
    assert file_version(tmp_path) == 0 and schema_ver(ddb) == 0


def test_step_functions_down_is_retried(client, acme, migrations, sfn, tmp_path):
    migrations(1, V1)
    sfn.state = "down"
    resp = migrate(client, 1)
    assert resp.status_code == 503 and resp.json()["error"]["code"] == "MIGRATION_RETRY"
    assert file_version(tmp_path) == 0


def test_without_token_still_applies(client, acme, migrations, sfn, ddb):
    migrations(1, V1)
    assert migrate(client, 1, token=None).json()["outcome"] == "applied"
    assert sfn.calls == [] and schema_ver(ddb) == 1


def test_failed_schema_ver_write_is_retried_and_repaired(
    client, acme, migrations, sfn, ddb, catalog, monkeypatch
):
    migrations(1, V1)
    real = catalog.record_schema_ver

    def unreachable(*_args):
        raise RuntimeError("dynamodb unreachable")

    monkeypatch.setattr(catalog, "record_schema_ver", unreachable)
    assert migrate(client, 1).status_code == 503  # the message stays on the queue
    assert "success" not in sfn.names()

    monkeypatch.setattr(catalog, "record_schema_ver", real)
    resp = migrate(client, 1)  # the redelivery
    assert resp.json()["outcome"] == "already_applied"
    assert schema_ver(ddb) == 1
    assert sfn.names()[-1] == "success"


def test_not_the_owner(client, migrations):
    resp = migrate(client, 1, tenant="nobody")
    assert resp.status_code == 409 and resp.json()["error"]["code"] == "WRONG_OWNER"


@pytest.mark.parametrize("status", ["DELETING", "DELETED"])
def test_deleted_tenant_is_reported_failed(client, acme, migrations, sfn, set_status, status):
    migrations(1, V1)
    set_status("acme", status)
    assert migrate(client, 1).json()["outcome"] == "failed"
    assert status in sfn.calls[-1][1]["cause"]


def test_suspended_tenant_is_migrated(client, acme, migrations, set_status):
    migrations(1, V1)
    set_status("acme", "SUSPENDED")
    assert migrate(client, 1).json()["outcome"] == "applied"


def test_provisioning_tenant_is_retried(client, acme, migrations, set_status):
    migrations(1, V1)
    set_status("acme", "PROVISIONING")
    assert migrate(client, 1).status_code == 503


def test_invalid_request(client, migrations):
    resp = client.post("/tenants/acme/migrate", json={"version": 1, "sql_key": "tenants/x"})
    assert resp.status_code == 400 and resp.json()["error"]["code"] == "INVALID_MIGRATION"


def test_no_bucket_configured(client, acme, monkeypatch):
    monkeypatch.setattr(main, "_migration_source", None)
    assert migrate(client, 1).status_code == 503


def test_drain_rolls_back_a_running_migration(client, acme, migrations, sfn, tmp_path):
    """CL-10 + CL-11: a drain that starts while up.sql runs must not let it commit after the
    final sync. The migration rolls back (retried on the next owner); the drain succeeds."""
    migrations(1, BIG)
    result = {}
    worker = threading.Thread(target=lambda: result.update(resp=migrate(client, 1)))
    worker.start()
    deadline = time.monotonic() + 5
    while not main._lock_for("acme").locked():  # up.sql is running
        assert time.monotonic() < deadline
        time.sleep(0.01)

    drained = client.post("/tenants/acme/drain", json={"epoch": 1})
    worker.join(timeout=30)

    assert drained.status_code == 200
    assert result["resp"].status_code == 409  # retry: on the new owner
    assert file_version(tmp_path) == 0 and "big" not in tables(tmp_path / "acme.db")
    assert "success" not in sfn.names() and "failure" not in sfn.names()


def test_schema_ver_only_moves_forward_and_never_creates_rows(catalog, ddb, set_status):
    set_status("acme", "ACTIVE")
    assert catalog.record_schema_ver("acme", 2) is True
    assert catalog.record_schema_ver("acme", 1) is False
    assert schema_ver(ddb) == 2
    assert catalog.record_schema_ver("ghost", 1) is False
    assert "Item" not in ddb.get_item(TableName="tenants", Key={"tenant_id": {"S": "ghost"}})


# ---- dispatch: here, or forwarded to the owner ----------------------------------------------


def job(tenant="acme", version=1):
    return MigrationJob(tenant, version, f"migrations/v{version}/up.sql", TOKEN)


def test_dispatch_runs_locally_when_this_task_owns_it(client, acme, migrations, placement, catalog):
    migrations(1, V1)
    forwarded = []
    result = main.dispatch_migration(job(), placement, catalog, forward=lambda *a: forwarded.append(a))
    assert result["outcome"] == "applied" and forwarded == []


def test_dispatch_forwards_to_the_owner(client, migrations, placement, catalog):
    placement.acquire("acme", "task-other", owner_addr="10.0.0.7:8080")
    forwarded = []

    def forward(addr, j):
        forwarded.append((addr, j))
        return {"outcome": "applied"}

    assert main.dispatch_migration(job(), placement, catalog, forward=forward) == {"outcome": "applied"}
    assert forwarded == [("10.0.0.7:8080", job())]


def test_dispatch_without_a_live_owner_is_retried(client, migrations, placement, catalog, clock):
    with pytest.raises(Transient):
        main.dispatch_migration(job(), placement, catalog, forward=lambda *a: None)
    placement.acquire("acme", "task-other", owner_addr="10.0.0.7:8080")
    clock.advance(main.LEASE_SECONDS * 1000 + 1)
    with pytest.raises(Transient):
        main.dispatch_migration(job(), placement, catalog, forward=lambda *a: None)


def test_forward_failure_is_retried(client, migrations, placement, catalog):
    placement.acquire("acme", "task-other", owner_addr="127.0.0.1:1")  # nothing listens
    with pytest.raises(Transient):
        main.dispatch_migration(job(), placement, catalog)


# ---- the queue consumer --------------------------------------------------------------------


@pytest.fixture
def queue(ddb):
    sqs = boto3.client("sqs", region_name=REGION)
    url = sqs.create_queue(QueueName="mtdb-dev-migrations-q")["QueueUrl"]
    return sqs, url


def send(queue, body):
    sqs, url = queue
    sqs.send_message(QueueUrl=url, MessageBody=body if isinstance(body, str) else json.dumps(body))


def counts(queue):
    sqs, url = queue
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"])


MESSAGE = {"tenant_id": "acme", "version": 1, "sql_key": "migrations/v1/up.sql",
           "task_token": TOKEN, "requested_at": "2026-12-16T05:00:00Z"}


def test_consumer_deletes_a_finished_job(queue, sfn):
    done = []
    consumer = MigrationConsumer(queue[0], queue[1], done.append, Callbacks(sfn), wait_seconds=0)
    send(queue, MESSAGE)
    assert consumer.poll_once() == 1
    assert done == [MigrationJob.parse(MESSAGE)]
    assert counts(queue) == 0


def test_consumer_leaves_a_job_that_must_be_retried(queue, sfn):
    def not_yet(_job):
        raise Transient("owner is moving")

    consumer = MigrationConsumer(queue[0], queue[1], not_yet, Callbacks(sfn), wait_seconds=0)
    send(queue, MESSAGE)
    consumer.poll_once()
    assert counts(queue) == 1  # comes back after the visibility timeout


def test_consumer_reports_and_deletes_an_invalid_message(queue, sfn):
    consumer = MigrationConsumer(queue[0], queue[1], lambda j: None, Callbacks(sfn), wait_seconds=0)
    send(queue, {**MESSAGE, "version": "three"})
    consumer.poll_once()
    assert counts(queue) == 0
    [(name, call)] = sfn.calls
    assert name == "failure" and call["taskToken"] == TOKEN and "invalid" in call["cause"]


def test_consumer_deletes_an_invalid_message_without_a_token(queue, sfn):
    consumer = MigrationConsumer(queue[0], queue[1], lambda j: None, Callbacks(sfn), wait_seconds=0)
    send(queue, "garbage")
    consumer.poll_once()
    assert counts(queue) == 0 and sfn.calls == []


def test_end_to_end_from_queue_to_callback(client, acme, migrations, queue, sfn, placement, catalog, ddb):
    migrations(1, V1)
    consumer = MigrationConsumer(
        queue[0], queue[1], lambda j: main.dispatch_migration(j, placement, catalog),
        Callbacks(sfn), wait_seconds=0,
    )
    send(queue, MESSAGE)
    send(queue, MESSAGE)  # SQS standard may deliver twice
    consumer.poll_once()
    consumer.poll_once()

    assert counts(queue) == 0
    assert schema_ver(ddb) == 1
    assert sfn.names() == ["heartbeat", "success", "heartbeat", "success"]


# ---- startup: region and failure isolation ---------------------------------------------------

QUEUE_URL = "https://sqs.us-east-2.amazonaws.com/123456789012/mtdb-dev-migrations-q"


@pytest.fixture
def no_region_env(monkeypatch):
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)


def test_region_comes_from_the_queue_url(no_region_env, monkeypatch):
    monkeypatch.setenv("AWS_REGION", "eu-west-1")  # the queue's region wins
    assert main.migrations_region(QUEUE_URL, None) == "us-east-2"


def test_region_without_a_queue_url(no_region_env, monkeypatch):
    assert main.migrations_region(None, "us-west-2") == "us-west-2"
    assert main.migrations_region(None, None) is None
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-south-1")
    assert main.migrations_region(None, "us-west-2") == "ap-south-1"


def replication_config(tmp_path, region=None):
    from app.replication import ReplicationConfig

    return ReplicationConfig(bucket=BUCKET, region=region, config_dir=tmp_path, data_dir=tmp_path)


@pytest.fixture
def fresh_migration_globals(monkeypatch):
    monkeypatch.setattr(main, "_migration_source", None)
    monkeypatch.setattr(main, "_callbacks", None)


def test_clients_get_an_explicit_region(
    no_region_env, fresh_migration_globals, monkeypatch, tmp_path, placement, catalog
):
    monkeypatch.setenv("MIGRATIONS_QUEUE_URL", QUEUE_URL)
    made = []

    def factory(service, region_name=None):
        made.append((service, region_name))
        return object()

    stop = threading.Event()
    stop.set()  # the consumer thread exits at once
    thread = main.start_migrations(
        replication_config(tmp_path), placement, catalog, stop, client_factory=factory
    )
    thread.join(timeout=5)

    assert sorted(made) == [("s3", "us-east-2"), ("sqs", "us-east-2"), ("stepfunctions", "us-east-2")]
    assert main._callbacks is not None and main._migration_source is not None


def test_setup_failure_leaves_migrations_off_instead_of_raising(
    fresh_migration_globals, monkeypatch, tmp_path, placement, catalog, caplog
):
    monkeypatch.setenv("MIGRATIONS_QUEUE_URL", QUEUE_URL)

    def broken(*_args, **_kwargs):
        raise RuntimeError("cannot build client")

    result = main.start_migrations(
        replication_config(tmp_path), placement, catalog, threading.Event(), client_factory=broken
    )
    assert result is None
    assert main._callbacks is None and main._migration_source is None
    assert "migrations are OFF" in caplog.text


def test_no_region_anywhere_leaves_migrations_off(
    no_region_env, fresh_migration_globals, monkeypatch, tmp_path, placement, catalog
):
    monkeypatch.delenv("MIGRATIONS_QUEUE_URL", raising=False)
    assert main.start_migrations(replication_config(tmp_path), placement, catalog, threading.Event()) is None
    assert main._callbacks is None


def test_worker_starts_without_aws_region(
    no_region_env, fresh_migration_globals, monkeypatch, tmp_path, placement, catalog
):
    """The real startup, as in the ECS container: the CDK doesn't set AWS_REGION there.
    Before the fix, building the Step Functions client raised NoRegionError and the worker
    never started."""
    from fastapi.testclient import TestClient

    monkeypatch.setattr(main, "get_placement_client", lambda: placement)
    monkeypatch.setattr(main, "get_tenant_catalog", lambda: catalog)
    monkeypatch.setattr(main, "_replicator", None)
    monkeypatch.setattr(main, "_leases", {})
    monkeypatch.setattr(main, "_shutting_down", threading.Event())
    monkeypatch.setattr(main, "DATA_DIR", tmp_path)
    monkeypatch.setenv("TENANT_BUCKET_NAME", BUCKET)
    monkeypatch.delenv("TENANT_BUCKET_REGION", raising=False)
    monkeypatch.setenv("MIGRATIONS_QUEUE_URL", QUEUE_URL)
    monkeypatch.setenv("LITESTREAM_CONFIG_DIR", str(tmp_path / "ls"))

    with TestClient(main.app) as started:
        assert started.get("/health").status_code == 200
        assert main._callbacks._sfn.meta.region_name == "us-east-2"
