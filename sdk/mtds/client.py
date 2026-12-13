"""Tenant client: Cognito login, query / execute / batch, retries with backoff."""

import base64
import json
import random
import time
import urllib.error
import urllib.request

from .errors import AuthError, LoginError, QuotaExceededError, UnavailableError, from_response

DEFAULT_REGION = "us-east-2"
DEFAULT_CLIENT_ID = "2pei2arukr56bnjf0capp53urh"  # public SDK app client (no secret)
RETRY_STATUSES = {429, 502, 503, 504}
REFRESH_SKEW_S = 60


def _urllib_transport(method, url, headers, body, timeout):
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers or {}), err.read()


def _jwt_exp(token):
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return int(json.loads(base64.urlsafe_b64decode(payload))["exp"])
    except (IndexError, KeyError, TypeError, ValueError):
        return None


def _retry_after(headers):
    for key, value in (headers or {}).items():
        if key.lower() == "retry-after":
            try:
                return float(value)
            except ValueError:
                return None
    return None


def _statement(sql, params=None):
    body = {"sql": sql}
    if params is not None:
        body["params"] = list(params)
    return body


def _normalize(stmt):
    if isinstance(stmt, str):
        return {"sql": stmt}
    if isinstance(stmt, dict):
        return stmt
    sql, params = stmt
    return _statement(sql, params)


class Client:
    """
    >>> db = Client.from_password(API_URL, "tenant-a-user@example.com", "...")
    >>> db.execute("create table t (x int)")
    >>> db.query("select * from t where x = ?", [1])
    """

    def __init__(
        self,
        api_url,
        *,
        access_token=None,
        refresh_token=None,
        region=DEFAULT_REGION,
        client_id=DEFAULT_CLIENT_ID,
        max_retries=4,
        backoff_base=0.25,
        backoff_cap=8.0,
        timeout=15.0,
        transport=None,
        sleep=time.sleep,
        clock=time.time,
        rng=random.random,
    ):
        self.api_url = api_url.rstrip("/") + "/"
        self.region = region
        self.client_id = client_id
        self.access_token = access_token
        self.refresh_token = refresh_token
        self._exp = _jwt_exp(access_token) if access_token else None
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.timeout = timeout
        self.retries = 0  # total retries performed (handy for demos / metrics)
        self._transport = transport or _urllib_transport
        self._sleep = sleep
        self._clock = clock
        self._rng = rng

    @classmethod
    def from_password(cls, api_url, username, password, **kwargs):
        client = cls(api_url, **kwargs)
        client.login(username, password)
        return client

    # ---- auth --------------------------------------------------------------

    def login(self, username, password):
        self._store(self._cognito({
            "AuthFlow": "USER_PASSWORD_AUTH",
            "ClientId": self.client_id,
            "AuthParameters": {"USERNAME": username, "PASSWORD": password},
        }))

    def refresh(self):
        if not self.refresh_token:
            raise AuthError(401, "NO_REFRESH_TOKEN", "Session expired; log in again")
        self._store(self._cognito({
            "AuthFlow": "REFRESH_TOKEN_AUTH",
            "ClientId": self.client_id,
            "AuthParameters": {"REFRESH_TOKEN": self.refresh_token},
        }))

    def _store(self, resp):
        result = resp.get("AuthenticationResult")
        if not result:
            raise LoginError(400, resp.get("ChallengeName", "CHALLENGE_REQUIRED"),
                             "Cognito requires an extra step (e.g. new password)")
        self.access_token = result["AccessToken"]
        self.refresh_token = result.get("RefreshToken", self.refresh_token)
        self._exp = _jwt_exp(self.access_token)

    def _cognito(self, payload):
        status, _, raw = self._transport(
            "POST",
            f"https://cognito-idp.{self.region}.amazonaws.com/",
            {
                "Content-Type": "application/x-amz-json-1.1",
                "X-Amz-Target": "AWSCognitoIdentityProviderService.InitiateAuth",
            },
            json.dumps(payload).encode(),
            self.timeout,
        )
        data = json.loads(raw or b"{}")
        if status != 200:
            code = str(data.get("__type", "LOGIN_FAILED")).split("#")[-1]
            raise LoginError(status, code, data.get("message", "Login failed"))
        return data

    # ---- data API ------------------------------------------------------------

    def query(self, sql, params=None):
        """Read: POST /v1/query."""
        return self._post("v1/query", _statement(sql, params))

    def execute(self, sql, params=None):
        """Write / DDL: POST /v1/exec."""
        return self._post("v1/exec", _statement(sql, params))

    def batch(self, statements):
        """Several statements in one transaction: POST /v1/batch.

        Each item: "sql", ("sql", [params]) or {"sql": ..., "params": [...]}.
        """
        return self._post("v1/batch", {"statements": [_normalize(s) for s in statements]})

    # ---- plumbing --------------------------------------------------------------

    def _post(self, path, payload):
        if self.access_token is None:
            raise AuthError(401, "NOT_LOGGED_IN", "Call login() first")
        if self._exp and self.refresh_token and self._clock() > self._exp - REFRESH_SKEW_S:
            self.refresh()
        body = json.dumps(payload).encode()
        refreshed = False
        attempt = 0
        while True:
            headers = {"Authorization": f"Bearer {self.access_token}", "Content-Type": "application/json"}
            try:
                status, resp_headers, raw = self._transport("POST", self.api_url + path, headers, body, self.timeout)
            except OSError as exc:
                if attempt >= self.max_retries:
                    raise UnavailableError(0, "NETWORK_ERROR", str(exc)) from exc
                self._backoff(attempt, None)
                attempt += 1
                continue

            if 200 <= status < 300:
                return json.loads(raw or b"{}")

            err = from_response(status, raw)
            if status == 401 and not refreshed and self.refresh_token:
                self.refresh()
                refreshed = True
                continue
            retryable = status in RETRY_STATUSES and not isinstance(err, QuotaExceededError)
            if retryable and attempt < self.max_retries:
                self._backoff(attempt, _retry_after(resp_headers))
                attempt += 1
                continue
            raise err

    def _backoff(self, attempt, retry_after):
        # Honour Retry-After; otherwise exponential backoff with full jitter.
        if retry_after is not None:
            delay = retry_after
        else:
            delay = self._rng() * min(self.backoff_cap, self.backoff_base * 2**attempt)
        self.retries += 1
        self._sleep(delay)
