# mtds: Python client for the multi-tenant datastore (ID-09)

No dependencies (standard library only). Python 3.10+.

```bash
pip install -e sdk/          # or: PYTHONPATH=sdk python ...
```

## Usage

```python
from mtds import Client, ThrottledError, ForbiddenError

API = "https://ilgwxqjlw1.execute-api.us-east-2.amazonaws.com/dev/"
db = Client.from_password(API, "tenant-a-user@example.com", "<password>")

db.execute("create table notes (id integer primary key, body text)")
db.execute("insert into notes (body) values (?)", ["hello"])
rows = db.query("select * from notes where id = ?", [1])

db.batch([
    "insert into notes (body) values ('a')",
    ("insert into notes (body) values (?)", ["b"]),
])
```

Your tenant comes from your login; you never pass a tenant id.

## What it handles for you

| Situation | Behaviour |
|---|---|
| 429 `THROTTLED`, 503, 502/504, network error | retried with exponential backoff + jitter (honours `Retry-After`), up to `max_retries=4` |
| 429 `QUOTA_EXCEEDED` | not retried: raises `QuotaExceededError` |
| access token about to expire / 401 | refreshed once with the refresh token, request retried |
| any other error | raises a typed exception with `.status`, `.code`, `.message`, `.request_id` |

Exceptions: `InvalidRequestError` (400), `AuthError` (401), `ForbiddenError` (403),
`NotFoundError` (404), `ThrottledError` / `QuotaExceededError` (429), `UnavailableError` (503),
`ServerError` (5xx), `LoginError` (Cognito). All inherit `MtdsError`.

## CLI

```bash
export MTDS_API_URL=... MTDS_USERNAME=... MTDS_PASSWORD=...
PYTHONPATH=sdk python -m mtds query "select 1"
PYTHONPATH=sdk python sdk/examples/burst.py     # 30 back-to-back queries; 429s absorbed by backoff
```

Tests: `make sdk-test`.
