import base64
import json

import pytest
from mtds import (
    AuthError,
    Client,
    InvalidRequestError,
    LoginError,
    QuotaExceededError,
    ThrottledError,
)

NOW = 1_000_000


def _b64(obj):
    return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()


def tok(exp):
    return f"{_b64({'alg': 'none'})}.{_b64({'exp': exp})}.sig"


def auth(access, refresh="r1"):
    return (200, {"AuthenticationResult": {"AccessToken": access, "RefreshToken": refresh}})


def err(status, code, headers=None):
    return (status, {"error": {"code": code, "message": "m", "request_id": "rid"}}, headers or {})


class FakeTransport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, method, url, headers, body, timeout):
        self.calls.append({"url": url, "headers": headers, "body": json.loads(body) if body else None})
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        status, payload, *rest = r
        return status, (rest[0] if rest else {}), json.dumps(payload).encode()


def make(responses, **kwargs):
    t = FakeTransport(responses)
    sleeps = []
    c = Client("https://api.example/dev", transport=t, sleep=sleeps.append,
               clock=lambda: NOW, rng=lambda: 1.0, **kwargs)
    return c, t, sleeps


def test_login_then_query():
    c, t, _ = make([auth(tok(NOW + 3600)), (200, {"tenant_id": "tenant-a"})])
    c.login("u", "p")
    assert c.query("select 1") == {"tenant_id": "tenant-a"}
    assert t.calls[0]["headers"]["X-Amz-Target"] == "AWSCognitoIdentityProviderService.InitiateAuth"
    assert t.calls[0]["body"]["AuthFlow"] == "USER_PASSWORD_AUTH"
    assert t.calls[1]["url"] == "https://api.example/dev/v1/query"
    assert t.calls[1]["headers"]["Authorization"] == f"Bearer {tok(NOW + 3600)}"
    assert t.calls[1]["body"] == {"sql": "select 1"}


def test_bad_password_raises_login_error():
    c, _, _ = make([(400, {"__type": "NotAuthorizedException", "message": "Incorrect username or password."})])
    with pytest.raises(LoginError) as e:
        c.login("u", "wrong")
    assert e.value.code == "NotAuthorizedException"


def test_retries_429_and_503_with_backoff():
    c, _, sleeps = make([err(429, "THROTTLED"), err(503, "SERVICE_UNAVAILABLE"), (200, {"ok": 1})], access_token="t")
    assert c.query("select 1") == {"ok": 1}
    assert sleeps == [0.25, 0.5]
    assert c.retries == 2


def test_gives_up_after_max_retries():
    c, _, sleeps = make([err(429, "THROTTLED")] * 3, access_token="t", max_retries=2)
    with pytest.raises(ThrottledError):
        c.query("select 1")
    assert len(sleeps) == 2


def test_quota_exceeded_is_not_retried():
    c, _, sleeps = make([err(429, "QUOTA_EXCEEDED")], access_token="t")
    with pytest.raises(QuotaExceededError):
        c.query("select 1")
    assert sleeps == []


def test_retry_after_header_is_honoured():
    c, _, sleeps = make([err(429, "THROTTLED", {"Retry-After": "3"}), (200, {})], access_token="t")
    c.query("select 1")
    assert sleeps == [3.0]


def test_400_not_retried_and_carries_details():
    c, _, sleeps = make([err(400, "INVALID_REQUEST")], access_token="t")
    with pytest.raises(InvalidRequestError) as e:
        c.execute("bad")
    assert (e.value.code, e.value.request_id, sleeps) == ("INVALID_REQUEST", "rid", [])


def test_401_refreshes_once_then_retries():
    new = tok(NOW + 7200)
    c, t, _ = make([err(401, "UNAUTHORIZED"), auth(new), (200, {"ok": 1})],
                   access_token=tok(NOW + 3600), refresh_token="r1")
    assert c.query("select 1") == {"ok": 1}
    assert t.calls[1]["body"]["AuthFlow"] == "REFRESH_TOKEN_AUTH"
    assert t.calls[2]["headers"]["Authorization"] == f"Bearer {new}"


def test_second_401_raises():
    c, _, _ = make([err(401, "UNAUTHORIZED"), auth(tok(NOW + 7200)), err(401, "UNAUTHORIZED")],
                   access_token=tok(NOW + 3600), refresh_token="r1")
    with pytest.raises(AuthError):
        c.query("select 1")


def test_expiring_token_refreshed_before_request():
    c, t, _ = make([auth(tok(NOW + 3600)), (200, {})], access_token=tok(NOW + 30), refresh_token="r1")
    c.query("select 1")
    assert t.calls[0]["body"]["AuthFlow"] == "REFRESH_TOKEN_AUTH"


def test_network_error_is_retried():
    c, _, sleeps = make([OSError("connection reset"), (200, {"ok": 1})], access_token="t")
    assert c.query("select 1") == {"ok": 1}
    assert len(sleeps) == 1


def test_batch_normalizes_statements():
    c, t, _ = make([(200, {})], access_token="t")
    c.batch(["select 1", ("insert into t values (?)", [1]), {"sql": "select 2"}])
    assert t.calls[0]["url"].endswith("/v1/batch")
    assert t.calls[0]["body"] == {"statements": [
        {"sql": "select 1"},
        {"sql": "insert into t values (?)", "params": [1]},
        {"sql": "select 2"},
    ]}


def test_not_logged_in():
    c, _, _ = make([])
    with pytest.raises(AuthError):
        c.query("select 1")
