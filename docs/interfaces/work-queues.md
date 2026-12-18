# Work queues and DLQs (CP-10)

Two SQS queues (us-east-2) that carry per-tenant background work from the control plane to the
query tasks, each with a dead-letter queue and an alarm on it. Defined in
`controller/infra/control_plane/work_queues.py` (`ControlPlaneStack`).

**Done when (issue #14):** migrations-q and maintenance-q each with DLQ + redrive policy; DLQ
depth alarm.

```
producer ──► mtdb-dev-migrations-q  ──► query task (CL-11) ──► SendTaskSuccess / Failure (CP-11)
                   │ 5th failed receive
                   ▼
             mtdb-dev-migrations-dlq  ──► alarm mtdb-dev-migrations-dlq-depth

producer ──► mtdb-dev-maintenance-q ──► query task (CL-12)
                   │ 5th failed receive
                   ▼
             mtdb-dev-maintenance-dlq ──► alarm mtdb-dev-maintenance-dlq-depth
```

## Queues

| | migrations | maintenance |
|---|---|---|
| Queue | `mtdb-dev-migrations-q` | `mtdb-dev-maintenance-q` |
| DLQ | `mtdb-dev-migrations-dlq` | `mtdb-dev-maintenance-dlq` |
| Producer | CP-11 canary migration state machine | CP-12 maintenance scheduling (EventBridge) |
| Consumer | CL-11 migration worker (query task) | CL-12 maintenance worker (query task) |
| Visibility timeout | 5 min | 15 min |
| URL in SSM | `/mtdb/dev/control-plane/migrations-queue-url` | `/mtdb/dev/control-plane/maintenance-queue-url` |
| ARN in SSM | `/mtdb/dev/control-plane/migrations-queue-arn` | `/mtdb/dev/control-plane/maintenance-queue-arn` |
| DLQ alarm | `mtdb-dev-migrations-dlq-depth` | `mtdb-dev-maintenance-dlq-depth` |

Same for both:

| Setting | Value | Why |
|---|---|---|
| Type | standard (not FIFO) | Order per tenant comes from the producer: CP-11 waits for each wave, and every job is idempotent (below) |
| Redrive | to the DLQ after `maxReceiveCount` 5 | a message received 5 times without being deleted is a poison message |
| DLQ redrive-allow | `byQueue`, only its own source queue | nothing else can dead-letter into it |
| Retention | queue 4 days, DLQ 14 days (the SQS maximum) | a standard queue's DLQ keeps the original enqueue time, so the DLQ must keep messages longer than the queue |
| Long polling | 20 s `ReceiveMessageWaitTimeSeconds` | fewer empty receives |
| Encryption | SSE-SQS (SQS-managed keys) | no key policy to keep in step with producers; EventBridge can deliver to it (it cannot to a queue under the AWS-managed `aws/sqs` key) |
| Transport | queue policy denies any request without TLS (`aws:SecureTransport`) | |
| Alarm | `ApproximateNumberOfMessagesVisible` on the DLQ, Maximum over 5 min, `>= 1`, missing data = OK | one dead message is worth a look |

The alarms have no action yet (same as the CL-13 backup verifier alarm): they show up in the
CloudWatch console. Add an SNS topic when the team picks a place for alerts.

Names are fixed, like the tables, so the worker cluster stack can build the ARNs itself
(`arn:aws:sqs:us-east-2:<account>:mtdb-dev-migrations-q`). The control plane deploys after the
worker cluster, so the worker cluster must not wait on a control-plane SSM parameter at deploy
time. The SSM parameters are for code that looks the queue up at run time.

## Messages

JSON bodies. Every message is about exactly one tenant. Unknown fields are ignored.

### migrations-q

```json
{
  "tenant_id": "acme",
  "version": 3,
  "sql_key": "migrations/v3/up.sql",
  "task_token": "AQB4...",
  "requested_at": "2026-12-16T05:00:00Z"
}
```

| Field | Required | Meaning |
|---|---|---|
| `tenant_id` | yes | the tenant to migrate |
| `version` | yes | target `schema_ver` n: apply `up.sql` when the tenant is at n-1 |
| `sql_key` | yes | S3 key of the migration in the tenant bucket, `migrations/v{n}/up.sql` (CP-11 uploads it) |
| `task_token` | no | Step Functions callback token when CP-11 sends with `.waitForTaskToken`. The worker answers `SendTaskSuccess` with `{"tenant_id", "schema_ver"}` or `SendTaskFailure` with error `MigrationFailed` |
| `requested_at` | yes | ISO-8601 UTC |

### maintenance-q

```json
{"tenant_id": "acme", "job": "vacuum", "requested_at": "2026-12-16T05:00:00Z"}
```

| Field | Required | Meaning |
|---|---|---|
| `tenant_id` | yes | the tenant |
| `job` | yes | `vacuum`, `integrity_check` or `snapshot_compaction` |
| `requested_at` | yes | ISO-8601 UTC |

## Consumer rules (CL-11, CL-12)

1. **Delete only on success.** Delete the message once the job is done (or is already done).
   On an error, leave it: it comes back after the visibility timeout and counts as one of the 5
   receives.
2. **Be idempotent.** SQS standard can deliver a message twice. A migration applies `up.sql`
   and bumps `schema_ver` in one transaction, and only if `schema_ver` is still n-1; if it is
   already n, report success and delete. `vacuum`, `integrity_check` and
   `snapshot_compaction` are safe to repeat.
3. **Extend long jobs.** A job that may run past the visibility timeout calls
   `ChangeMessageVisibility` before it runs out, or a second task receives it meanwhile.
4. **Only the owner runs the job.** Any task may receive any message, but only the task that
   holds the tenant's lease (`holds()`, [placement-table.md](placement-table.md)) may touch its
   file. A task that does not hold the tenant must not simply let the message go back: every
   bounce counts toward the 5 receives, and with several tasks a healthy message could reach the
   DLQ. **Answer (CL-11): forward.** The receiving task forwards the job to the owner's
   `POST /tenants/{id}/migrate` (`owner_addr`) and deletes the message on `200`, so the DLQ
   keeps meaning "this job really failed". With no live owner (a move or failover in
   progress) the message is left and retried. CL-12 should do the same.
5. **Fail the callback on a permanent error.** For a migration that can never succeed (bad
   SQL), call `SendTaskFailure` and delete the message, so CP-11 sees the failure at once
   instead of waiting for the DLQ. CP-11 must still set a `TimeoutSeconds` on the wait, since
   a message that lands in the DLQ never answers its token.
6. **Check the token before applying.** When a migration message has a `task_token`, call
   `SendTaskHeartbeat` with it before running `up.sql`. If Step Functions answers
   `TaskTimedOut` or `InvalidToken`, the workflow that sent it has stopped waiting: delete the
   message without applying anything. This also covers a message somebody redrove from the
   DLQ by mistake.

### What CL-11 does with a migration message

Built: `worker-cluster/service/app/migrations.py`; details in the worker cluster readme
("Migrations"). The tenant's version is its SQLite file's `PRAGMA user_version`, set in the
same transaction as `up.sql`; the worker then copies it to `tenants.schema_ver` (forward only)
and answers the token. The success output is `{"tenant_id", "schema_ver"}`. `SendTaskFailure`
uses error `MigrationFailed` with the reason as `cause`, for: SQL errors, a version gap (the
tenant is below `version - 1`), a missing `up.sql`, a timeout (120 s), the size limit, a
`DELETING`/`DELETED` tenant, or an invalid message. A tenant already at `version` or past it
gets `SendTaskSuccess` with its current `schema_ver`.

## Grants

This construct makes no grants. Each user adds its own:

- CP-11: `work_queues.migrations.queue.grant_send_messages(state_machine)`
- CP-12: `targets.SqsQueue(work_queues.maintenance.queue)` on the schedule rule (adds the
  EventBridge queue policy)
- CL-11 / CL-12 (worker cluster stack; CL-11's are in place): `sqs:ReceiveMessage`, `sqs:DeleteMessage`,
  `sqs:ChangeMessageVisibility`, `sqs:GetQueueAttributes` on the queue ARN, plus
  `states:SendTaskSuccess`, `states:SendTaskFailure` and `states:SendTaskHeartbeat` for
  CL-11

## When the alarm goes off

The two DLQs are handled differently. A maintenance job carries nothing but the tenant and the
job, so it can be replayed as is. A migration job may carry a Step Functions `task_token`, and
replaying it is wrong once that token is dead (below).

### maintenance-dlq: bulk redrive

Fix the cause first (see the worker logs for the tenant), then move everything back:

```sh
aws sqs start-message-move-task --region us-east-2 \
  --source-arn arn:aws:sqs:us-east-2:<account>:mtdb-dev-maintenance-dlq
```

With no `--destination-arn`, each message goes back to the queue it came from. The jobs are
safe to repeat, so a duplicate does no harm.

### migrations-dlq: never bulk redrive

**Do not run `start-message-move-task` on `mtdb-dev-migrations-dlq`.** A redrive keeps the
message body as it was, including its `task_token`. By the time a message reaches the DLQ,
CP-11's wait on that token has usually timed out and the canary workflow has halted the wave.
A worker that receives the replayed message would still apply `up.sql` and bump
`schema_ver`, on a tenant the halted rollout no longer expects to change, and its callback
fails, so no workflow learns about it. Retry through CP-11 instead, which sends a new message
with a fresh token.

**1. Inspect.** Read the messages without deleting them (each comes back after 60 s):

```sh
DLQ_URL=$(aws sqs get-queue-url --region us-east-2 \
  --queue-name mtdb-dev-migrations-dlq --query QueueUrl --output text)

aws sqs receive-message --region us-east-2 --queue-url "$DLQ_URL" \
  --max-number-of-messages 10 --visibility-timeout 60 \
  --attribute-names ApproximateReceiveCount SentTimestamp \
  --query 'Messages[].{receipt: ReceiptHandle, sent: Attributes.SentTimestamp, body: Body}'
```

For each message note `tenant_id`, `version` and whether it has a `task_token`. Then check
where the tenant is now:

```sh
aws dynamodb get-item --region us-east-2 --table-name mtdb-dev-tenants \
  --key '{"tenant_id": {"S": "<tenant_id>"}}' \
  --projection-expression 'schema_ver, #s' --expression-attribute-names '{"#s": "status"}'
```

**2. Decide, one message at a time.**

| What you find | Do |
|---|---|
| `schema_ver` is already `version` | The job did run (a worker crashed after commit, before delete). Delete the message. If it had a token, the CP-11 run counted the tenant as failed: re-run that tenant through CP-11 so it is recorded as migrated |
| `schema_ver` is `version - 1`, message has a `task_token` | Find the cause in the worker logs and fix it. Then start CP-11 again for that version and tenant (or its wave); it uploads nothing new and sends a fresh message with a live token. Delete the old message |
| `schema_ver` is `version - 1`, no `task_token` | Sent outside CP-11 (by hand, for a test). Fix the cause, then send a new message with the same body to `mtdb-dev-migrations-q`, and delete the old one |
| Tenant is `DELETING` / `DELETED`, or `schema_ver` is past `version` | Nothing to do. Delete the message |

Do not send a message that still has a token back to the queue by hand, for the same reason
as above.

**3. Delete the handled message:**

```sh
aws sqs delete-message --region us-east-2 --queue-url "$DLQ_URL" \
  --receipt-handle '<receipt from step 1>'
```

(A receipt handle only works while the message is hidden: if 60 s have passed, receive it
again.) The alarm clears once the DLQ is empty.

To retry through CP-11, start `mtdb-dev-migrate-tenants` again with the same `version`. Use
`tenants` to limit it to the tenants you are fixing, for example
`make controller-migrate VERSION=3 TENANTS=acme`. See
[migration-workflow.md](migration-workflow.md).
