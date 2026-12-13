"""ID-08: live auth / isolation tests against the deployed edge API.

    export AWS_PROFILE=... TEST_USER_PASSWORD=...
    make edge-isolation

Needs AWS credentials: reads EdgeStack outputs, gets Cognito tokens for the two
test users, and temporarily suspends tenant-b (always restored).
"""

import base64
import json
import os
import time
import urllib.error
import urllib.request
import uuid

import boto3
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

pytestmark = pytest.mark.skipif(
    os.getenv("EDGE_LIVE") != "1", reason="live tests: run with EDGE_LIVE=1 (make edge-isolation)"
)

REGION = "us-east-2"
STACK = "EdgeStack"
TENANTS_TABLE = "mtdb-dev-tenants"
USER_A = os.getenv("TEST_USER_A", "tenant-a-user@example.com")
USER_B = os.getenv("TEST_USER_B", "tenant-b-user@example.com")
SUSPEND_DEADLINE_S = 30


# ---- fixtures ---------------------------------------------------------------

@pytest.fixture(scope="module")
def outputs():
    stack = boto3.client("cloudformation", region_name=REGION).describe_stacks(StackName=STACK)
    return {o["OutputKey"]: o["OutputValue"] for o in stack["Stacks"][0]["Outputs"]}


@pytest.fixture(scope="module")
def api(outputs):
    return outputs["ApiUrl"]


def _login(outputs, user):
    resp = boto3.client("cognito-idp", region_name=REGION).initiate_auth(
        AuthFlow="USER_PASSWORD_AUTH",
        ClientId=outputs["SdkClientId"],
        AuthParameters={"USERNAME": user, "PASSWORD": os.environ["TEST_USER_PASSWORD"]},
    )
    return resp["AuthenticationResult"]


@pytest.fixture(scope="module")
def auth_a(outputs):
    return _login(outputs, USER_A)


@pytest.fixture(scope="module")
def auth_b(outputs):
    return _login(outputs, USER_B)


# ---- helpers ----------------------------------------------------------------

def call(api, path="v1/query", token=None, body=None, method="POST", headers=None):
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    if token is not None:
        hdrs["Authorization"] = f"Bearer {token}"
    data = json.dumps(body if body is not None else {"sql": "select 1"}).encode() if method == "POST" else None
    for attempt in range(3):
        req = urllib.request.Request(api.rstrip("/") + "/" + path, data=data, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as err:
            raw = err.read()
            if err.code == 429 and attempt < 2:  # tenant-a is limited to 2 rps (ID-07)
                time.sleep(1.5)
                continue
            try:
                return err.code, json.loads(raw)
            except ValueError:
                return err.code, {"raw": raw.decode(errors="replace")}


def code(body):
    return body.get("error", {}).get("code")


def _b64(obj):
    return base64.urlsafe_b64encode(json.dumps(obj, separators=(",", ":")).encode()).rstrip(b"=").decode()


def _unb64(seg):
    return json.loads(base64.urlsafe_b64decode(seg + "=" * (-len(seg) % 4)))


def forge(real_token, **overrides):
    """Same header/claims as a real Cognito token, signed with OUR key."""
    header = jwt.get_unverified_header(real_token)
    claims = jwt.decode(real_token, options={"verify_signature": False})
    claims.update(overrides)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": header["kid"]})


def set_status(tenant_id, status):
    boto3.resource("dynamodb", region_name=REGION).Table(TENANTS_TABLE).update_item(
        Key={"tenant_id": tenant_id},
        UpdateExpression="SET #s = :s",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": status},
    )


def wait_for(api, token, want, deadline_s):
    start = time.monotonic()
    while True:
        status, _ = call(api, token=token)
        elapsed = time.monotonic() - start
        if status == want:
            return elapsed
        if elapsed > deadline_s:
            return None
        time.sleep(2)


# ---- tenant identity comes only from the token -------------------------------

def test_each_tenant_sees_only_itself(api, auth_a, auth_b):
    for auth, tenant in ((auth_a, "tenant-a"), (auth_b, "tenant-b")):
        status, body = call(api, token=auth["AccessToken"])
        assert status == 200, body
        assert body["tenant_id"] == tenant


def test_header_or_query_cannot_switch_tenant(api, auth_a):
    status, body = call(api, path="v1/query?tenant_id=tenant-b", token=auth_a["AccessToken"],
                        headers={"X-Tenant-Id": "tenant-b"})
    assert status == 200, body
    assert body["tenant_id"] == "tenant-a"


def test_body_cannot_name_a_tenant(api, auth_a):
    status, body = call(api, token=auth_a["AccessToken"], body={"sql": "select 1", "tenant_id": "tenant-b"})
    assert status == 400 and code(body) == "INVALID_REQUEST", body


# ---- bad tokens ---------------------------------------------------------------

@pytest.mark.parametrize("token", [None, "garbage", "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.e30."],
                         ids=["missing", "garbage", "alg-none"])
def test_missing_or_malformed_token(api, token):
    status, body = call(api, token=token)
    assert status == 401 and code(body) == "UNAUTHORIZED", body


def test_tampered_token_rejected(api, auth_a):
    header, payload, sig = auth_a["AccessToken"].split(".")
    claims = _unb64(payload)
    claims["tenant_id"] = "tenant-b"
    status, body = call(api, token=".".join([header, _b64(claims), sig]))
    assert status == 401, body


def test_forged_token_rejected(api, auth_a):
    status, body = call(api, token=forge(auth_a["AccessToken"], tenant_id="tenant-b"))
    assert status == 401, body


def test_expired_token_rejected(api, auth_a):
    past = int(time.time()) - 3600
    status, body = call(api, token=forge(auth_a["AccessToken"], iat=past - 3600, exp=past))
    assert status == 401, body


def test_id_token_rejected(api, auth_a):
    status, body = call(api, token=auth_a["IdToken"])
    assert status == 401, body


# ---- roles --------------------------------------------------------------------

def test_tenant_user_cannot_reach_admin(api, auth_a):
    status, body = call(api, path="v1/admin/tenants", token=auth_a["AccessToken"], method="GET")
    assert status == 403 and code(body) == "FORBIDDEN", body


# ---- data plane (needs ID-05) -------------------------------------------------

def _require_data_plane(api, token):
    status, body = call(api, token=token)
    if status == 200 and "note" in body:
        pytest.skip("needs ID-05: data routes still return a mock")
    if status == 404:
        pytest.skip(f"tenant not provisioned on the data plane yet: {body}")
    assert status == 200, body


def test_data_plane_cross_tenant_read(api, auth_a, auth_b):
    """tenant-a creates a table + row; tenant-b cannot see it."""
    a, b = auth_a["AccessToken"], auth_b["AccessToken"]
    _require_data_plane(api, a)
    _require_data_plane(api, b)
    table = f"iso_{uuid.uuid4().hex[:8]}"

    status, body = call(api, path="v1/exec", token=a, body={"sql": f"CREATE TABLE {table} (secret TEXT)"})
    assert status == 200, body
    status, body = call(api, path="v1/exec", token=a,
                        body={"sql": f"INSERT INTO {table} VALUES (?)", "params": ["tenant-a-only"]})
    assert status == 200, body
    status, body = call(api, token=a, body={"sql": f"SELECT secret FROM {table}"})
    assert status == 200 and body["rows"] == [["tenant-a-only"]], body

    status, body = call(api, token=b, body={"sql": f"SELECT secret FROM {table}"})
    assert status == 400 and "no such table" in json.dumps(body), body


# ---- suspension (runs last: flips tenant-b, always restores) -------------------

def test_suspended_tenant_blocked_within_30s(api, auth_a, auth_b):
    b, a = auth_b["AccessToken"], auth_a["AccessToken"]
    assert call(api, token=b)[0] == 200
    set_status("tenant-b", "SUSPENDED")
    try:
        elapsed = wait_for(api, b, 403, SUSPEND_DEADLINE_S)
        print(f"\n  tenant-b blocked {elapsed:.1f}s after suspension" if elapsed is not None else "")
        assert elapsed is not None, f"suspended tenant still allowed after {SUSPEND_DEADLINE_S}s"
        status, body = call(api, token=b)
        assert status == 403 and code(body) == "FORBIDDEN", body
        assert call(api, token=a)[0] == 200, "other tenants must be unaffected"
    finally:
        set_status("tenant-b", "ACTIVE")
        restored = wait_for(api, b, 200, 60)
        print(f"  tenant-b restored after {restored:.1f}s" if restored is not None else "  WARNING: tenant-b not restored")
