"""CL-11: schema migrations from mtdb-dev-migrations-q (CP-10), reported to Step Functions (CP-11).

The pieces here know nothing about leases; main.py decides where a job runs:

    MigrationJob.parse()   validate a queue message (or a forwarded request)
    MigrationSource        fetch migrations/v{n}/up.sql from the tenant bucket
    apply_migration()      run up.sql and bump the version in ONE SQLite transaction
    Callbacks              Step Functions task token: heartbeat, success, failure
    MigrationConsumer      long-poll the queue, hand each job to main.py, delete when done

Where the version lives. The tenant's own file is the source of truth: `PRAGMA user_version`,
set in the same transaction as up.sql, so the data and its version can never disagree, and
the version travels with the file into S3 backups and restores. `schema_ver` in the tenants
table is a copy, written after the commit (a conditional update that only moves it forward).
If that write fails, the message comes back, the file already says n, and the redelivery
only repeats the copy and the callback.

Idempotency (CP-10 consumer rule 2), by the file's user_version when the job runs:
    n - 1      apply up.sql, set n                              -> applied
    n or more  nothing to apply                                 -> already_applied
    below n-1  an earlier migration is missing: never skip one  -> failed (permanent)
"""

import json
import logging
import re
import sqlite3
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError

log = logging.getLogger("worker")

MIGRATIONS_PREFIX = "migrations/"  # must match infra/worker_cluster/storage_layout.py
MAX_SQL_BYTES = 1024 * 1024
# The Step Functions error name CP-11 matches on (work-queues.md).
FAILURE_ERROR = "MigrationFailed"
# SendTaskFailure's cause is capped at 32768 characters.
MAX_CAUSE = 32768
# Answers that mean the workflow stopped waiting on the token.
DEAD_TOKEN_CODES = {"TaskTimedOut", "InvalidToken", "TaskDoesNotExist"}
_TENANT_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")

APPLIED = "applied"
ALREADY_APPLIED = "already_applied"
FAILED = "failed"  # permanent: reported with SendTaskFailure, never retried
ABANDONED = "abandoned"  # the token was dead before we started: nothing applied


class BadJob(Exception):
    """The message can never be processed (missing or invalid fields)."""


class MigrationRejected(Exception):
    """up.sql can never succeed on this tenant: bad SQL, a version gap, too big or too slow."""


class MigrationInterrupted(Exception):
    """Stopped because the tenant is being drained or the task is shutting down. Rolled back;
    the job is retried, on the tenant's next owner."""


class Transient(Exception):
    """Try again later: leave the message on the queue."""


@dataclass(frozen=True)
class MigrationJob:
    tenant_id: str
    version: int
    sql_key: str
    task_token: str | None = None

    @classmethod
    def parse(cls, body: Any) -> "MigrationJob":
        """From a queue message body (JSON text) or an already-decoded dict. Unknown fields
        are ignored (CP-10). Raises BadJob."""
        if isinstance(body, str):
            try:
                body = json.loads(body)
            except json.JSONDecodeError as exc:
                raise BadJob(f"body is not JSON: {exc}") from None
        if not isinstance(body, dict):
            raise BadJob("body is not a JSON object")
        tenant_id = body.get("tenant_id")
        version = body.get("version")
        sql_key = body.get("sql_key")
        token = body.get("task_token") or None
        if not isinstance(tenant_id, str) or not _TENANT_ID.fullmatch(tenant_id):
            raise BadJob("tenant_id is missing or invalid")
        # bool is an int in Python; a version of `true` is a mistake, not 1.
        if not isinstance(version, int) or isinstance(version, bool) or version < 1:
            raise BadJob("version must be an integer >= 1")
        if (
            not isinstance(sql_key, str)
            or not sql_key.startswith(MIGRATIONS_PREFIX)
            or ".." in sql_key.split("/")
        ):
            raise BadJob(f"sql_key must be under {MIGRATIONS_PREFIX}")
        if token is not None and not isinstance(token, str):
            raise BadJob("task_token must be a string")
        return cls(tenant_id, version, sql_key, token)

    def to_dict(self) -> dict:
        body: dict = {"tenant_id": self.tenant_id, "version": self.version, "sql_key": self.sql_key}
        if self.task_token:
            body["task_token"] = self.task_token
        return body


def token_of(body: Any) -> str | None:
    """Best-effort task_token from a message that failed to parse, so CP-11 can still be told."""
    try:
        data = json.loads(body) if isinstance(body, str) else body
        token = data.get("task_token") if isinstance(data, dict) else None
        return token if isinstance(token, str) and token else None
    except (ValueError, AttributeError):
        return None


# ---- up.sql from S3 -------------------------------------------------------------------------


class MigrationSource:
    def __init__(self, s3: Any, bucket: str) -> None:
        self._s3 = s3
        self.bucket = bucket

    def fetch(self, key: str) -> str:
        """The migration's SQL. Raises MigrationRejected if it doesn't exist, is too big or
        isn't UTF-8 (CP-11 uploads it before sending, so a missing file is permanent), and
        Transient for anything else."""
        try:
            obj = self._s3.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in ("NoSuchKey", "404"):
                raise MigrationRejected(f"s3://{self.bucket}/{key} does not exist") from None
            raise Transient(f"reading s3://{self.bucket}/{key} failed: {code}") from exc
        except Exception as exc:
            raise Transient(f"reading s3://{self.bucket}/{key} failed: {exc}") from exc
        data = obj["Body"].read(MAX_SQL_BYTES + 1)
        if len(data) > MAX_SQL_BYTES:
            raise MigrationRejected(f"{key} is larger than {MAX_SQL_BYTES} bytes")
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            raise MigrationRejected(f"{key} is not UTF-8 text") from None


# ---- the transaction -----------------------------------------------------------------------

_SQLITE_FUNCTION = getattr(sqlite3, "SQLITE_FUNCTION", 31)
_SQLITE_TRANSACTION = getattr(sqlite3, "SQLITE_TRANSACTION", 22)
# Read-only introspection only, as for queries. Every other PRAGMA (user_version above all)
# is denied: the version is set by apply_migration, never by the script.
_SAFE_PRAGMAS = frozenset(
    {"table_info", "table_xinfo", "table_list", "index_list", "index_info", "index_xinfo",
     "foreign_key_list"}
)


def _migration_authorizer(action: int, arg1: str | None, arg2: str | None, *_rest) -> int:
    if action in (sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH):
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_PRAGMA:
        return sqlite3.SQLITE_OK if (arg1 or "").lower() in _SAFE_PRAGMAS else sqlite3.SQLITE_DENY
    if action == _SQLITE_FUNCTION and (arg2 or "").lower() == "load_extension":
        return sqlite3.SQLITE_DENY
    # BEGIN / COMMIT / ROLLBACK: the script must not end our transaction (a COMMIT halfway
    # through would leave half a migration). SAVEPOINTs nest inside it and are allowed.
    if action == _SQLITE_TRANSACTION:
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


@dataclass(frozen=True)
class Applied:
    outcome: str  # APPLIED or ALREADY_APPLIED
    schema_ver: int  # the file's user_version afterwards


def apply_migration(
    path: Path,
    version: int,
    sql: str,
    *,
    timeout_seconds: float,
    max_db_bytes: int,
    should_stop: Callable[[], bool] = lambda: False,
) -> Applied:
    """Apply `sql` to the database at `path` and set its user_version to `version`, in one
    transaction, only if user_version is version - 1. The caller holds the tenant lock.

    Raises MigrationRejected (rolled back; never succeeds on retry) or MigrationInterrupted
    (rolled back because should_stop() turned true; retry later).
    """
    # autocommit=True (Python 3.12+): sqlite3 issues no implicit BEGIN/COMMIT, not even
    # around executescript(), so the one transaction below is the only one.
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=rw", uri=True, autocommit=True)
    try:
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
        conn.execute(f"PRAGMA max_page_count = {max(1, max_db_bytes // page_size)}")
        conn.setlimit(sqlite3.SQLITE_LIMIT_ATTACHED, 0)
        conn.execute("BEGIN IMMEDIATE")
        current = conn.execute("PRAGMA user_version").fetchone()[0]
        if current >= version:
            conn.execute("ROLLBACK")
            return Applied(ALREADY_APPLIED, current)
        if current != version - 1:
            conn.execute("ROLLBACK")
            raise MigrationRejected(
                f"tenant is at schema version {current}; v{version} needs {version - 1} first"
            )

        deadline = time.monotonic() + timeout_seconds
        stopped = {"timeout": False, "interrupt": False}

        def progress() -> int:
            if should_stop():
                stopped["interrupt"] = True
                return 1
            if time.monotonic() > deadline:
                stopped["timeout"] = True
                return 1
            return 0

        conn.set_authorizer(_migration_authorizer)
        conn.set_progress_handler(progress, 1000)
        try:
            conn.executescript(sql)
            if not conn.in_transaction:  # belt and braces: the authorizer should stop this
                raise MigrationRejected("up.sql ended the migration's transaction")
        except sqlite3.Error as exc:
            if conn.in_transaction:
                conn.set_progress_handler(None, 0)
                conn.set_authorizer(None)
                conn.execute("ROLLBACK")
            if stopped["interrupt"]:
                raise MigrationInterrupted("tenant is being handed off; rolled back") from exc
            if stopped["timeout"]:
                raise MigrationRejected(f"up.sql ran over {timeout_seconds}s") from exc
            if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL:
                raise MigrationRejected(f"database would exceed {max_db_bytes} bytes") from exc
            raise MigrationRejected(f"up.sql failed: {exc}") from exc

        conn.set_progress_handler(None, 0)
        conn.set_authorizer(None)
        conn.execute(f"PRAGMA user_version = {int(version)}")
        conn.execute("COMMIT")
        return Applied(APPLIED, version)
    finally:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        conn.close()


# ---- Step Functions callbacks --------------------------------------------------------------


class Callbacks:
    """The CP-11 task token. Every method returns False if the workflow has stopped waiting
    (TaskTimedOut, InvalidToken, TaskDoesNotExist) and raises Transient on anything else."""

    def __init__(self, sfn: Any) -> None:
        self._sfn = sfn

    def _call(self, name: str, **kwargs) -> bool:
        try:
            getattr(self._sfn, name)(**kwargs)
            return True
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in DEAD_TOKEN_CODES:
                return False
            raise Transient(f"{name} failed: {code}") from exc
        except Exception as exc:
            raise Transient(f"{name} failed: {exc}") from exc

    def alive(self, token: str) -> bool:
        return self._call("send_task_heartbeat", taskToken=token)

    def succeed(self, token: str, tenant_id: str, schema_ver: int) -> bool:
        output = json.dumps({"tenant_id": tenant_id, "schema_ver": schema_ver})
        return self._call("send_task_success", taskToken=token, output=output)

    def fail(self, token: str, cause: str) -> bool:
        return self._call(
            "send_task_failure", taskToken=token, error=FAILURE_ERROR, cause=cause[:MAX_CAUSE]
        )


# ---- the queue ------------------------------------------------------------------------------


class MigrationConsumer:
    """Long-polls migrations-q, one message at a time, so a message never waits behind others
    long enough for its visibility timeout (5 min) to run out.

    `dispatch(job)` runs the job (here or on the owner) and returns normally when it is done
    for good (applied, already applied, failed and reported, or abandoned); the message is
    then deleted. If it raises, the message is left and comes back after the visibility
    timeout (CP-10 rule 1).
    """

    def __init__(
        self,
        sqs: Any,
        queue_url: str,
        dispatch: Callable[[MigrationJob], Any],
        callbacks: Callbacks | None,
        *,
        wait_seconds: int = 20,
    ) -> None:
        self._sqs = sqs
        self.queue_url = queue_url
        self._dispatch = dispatch
        self._callbacks = callbacks
        self._wait = wait_seconds

    def poll_once(self) -> int:
        """Receive and process at most one message. Returns how many were received."""
        resp = self._sqs.receive_message(
            QueueUrl=self.queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=self._wait
        )
        messages = resp.get("Messages", [])
        for message in messages:
            self.process(message)
        return len(messages)

    def process(self, message: dict) -> bool:
        """Handle one message; True if it was deleted."""
        body = message.get("Body", "")
        try:
            job = MigrationJob.parse(body)
        except BadJob as exc:
            log.error("migration message %s is invalid: %s", message.get("MessageId"), exc)
            token = token_of(body)
            if token and self._callbacks is not None:
                try:
                    self._callbacks.fail(token, f"invalid migration message: {exc}")
                except Transient:
                    log.exception("reporting the invalid message failed; will retry")
                    return False
            self._delete(message)  # it can never succeed: don't let it reach the DLQ
            return True
        try:
            self._dispatch(job)
        except Exception as exc:
            log.warning("migration v%s of %s not done yet: %s", job.version, job.tenant_id, exc)
            return False
        self._delete(message)
        return True

    def _delete(self, message: dict) -> None:
        self._sqs.delete_message(QueueUrl=self.queue_url, ReceiptHandle=message["ReceiptHandle"])

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.poll_once()
            except Exception:
                log.exception("receiving from %s failed", self.queue_url)
                stop.wait(5)
