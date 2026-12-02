import time
from types import SimpleNamespace

import aws_cdk as cdk
import jwt
import pytest
from aws_cdk.assertions import Match, Template
from cryptography.hazmat.primitives.asymmetric import rsa

from edge_api.edge_stack import EdgeStack
from lambdas.authorizer.handler import (
    StatusCache,
    Unauthorized,
    build_policy,
    decide,
    verify_token,
)

ISSUER = "https://cognito-idp.us-east-2.amazonaws.com/us-east-2_TEST"
CLIENTS = {"sdk-client-id"}
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


class FakeJwks:
    def get_signing_key_from_jwt(self, token):
        return SimpleNamespace(key=KEY.public_key())


def make_token(key=KEY, **overrides):
    claims = {
        "sub": "user-1",
        "iss": ISSUER,
        "exp": int(time.time()) + 300,
        "token_use": "access",
        "client_id": "sdk-client-id",
        "tenant_id": "tenant-a",
        "role": "tenant_user",
    }
    claims.update(overrides)
    return jwt.encode(claims, key, algorithm="RS256")


def verify(token):
    return verify_token(token, jwks_client=FakeJwks(), issuer=ISSUER, client_ids=CLIENTS)


def test_valid_token_returns_claims():
    assert verify(make_token())["tenant_id"] == "tenant-a"


def test_expired_token_rejected():
    with pytest.raises(Unauthorized):
        verify(make_token(exp=int(time.time()) - 10))


def test_forged_token_rejected():
    with pytest.raises(Unauthorized):
        verify(make_token(key=OTHER_KEY))


def test_id_token_rejected():
    with pytest.raises(Unauthorized):
        verify(make_token(token_use="id"))


def test_unknown_client_rejected():
    with pytest.raises(Unauthorized):
        verify(make_token(client_id="someone-else"))


def test_wrong_issuer_rejected():
    with pytest.raises(Unauthorized):
        verify(make_token(iss="https://evil.example.com"))


def test_active_tenant_allowed_with_context():
    allowed, ctx = decide(
        {"sub": "u", "tenant_id": "tenant-a", "role": "tenant_user"},
        lambda t: "ACTIVE",
    )
    assert allowed and ctx == {"tenant_id": "tenant-a", "role": "tenant_user", "sub": "u"}


@pytest.mark.parametrize("status", ["SUSPENDED", "PROVISIONING", "DELETING", "DELETED", None])
def test_non_active_tenant_denied(status):
    allowed, _ = decide({"sub": "u", "tenant_id": "t", "role": "tenant_user"}, lambda t: status)
    assert not allowed


def test_tenant_user_without_tenant_denied():
    allowed, _ = decide({"sub": "u", "role": "tenant_user"}, lambda t: "ACTIVE")
    assert not allowed


def test_admin_allowed_without_tenant_lookup():
    def boom(_):
        raise AssertionError("admins must not hit the tenants table")

    allowed, ctx = decide({"sub": "a", "role": "admin"}, boom)
    assert allowed and ctx["role"] == "admin"


def test_status_cache_expires_after_ttl():
    calls = []
    now = [1000.0]
    cache = StatusCache(lambda t: calls.append(t) or "ACTIVE", ttl_seconds=30, clock=lambda: now[0])
    cache.get("t")
    cache.get("t")
    assert len(calls) == 1
    now[0] += 31
    cache.get("t")
    assert len(calls) == 2


def test_policy_covers_whole_stage():
    p = build_policy("u", "Allow", "arn:aws:execute-api:us-east-2:1:abc/dev/GET/v1/query", {"tenant_id": "t"})
    assert p["policyDocument"]["Statement"][0]["Resource"] == "arn:aws:execute-api:us-east-2:1:abc/dev/*"
    assert p["context"] == {"tenant_id": "t"}


def test_authorizer_lambda_reads_tenants_table():
    app = cdk.App()
    stack = EdgeStack(app, "T", env=cdk.Environment(account="123456789012", region="us-east-2"))
    t = Template.from_stack(stack)
    t.has_resource_properties(
        "AWS::Lambda::Function",
        {
            "Environment": {
                "Variables": Match.object_like(
                    {"TENANTS_TABLE": "mtdb-dev-tenants", "STATUS_CACHE_SECONDS": "30"}
                )
            }
        },
    )
    t.has_resource_properties(
        "AWS::IAM::Policy",
        {
            "PolicyDocument": {
                "Statement": Match.array_with(
                    [Match.object_like({"Action": Match.array_with(["dynamodb:GetItem"])})]
                )
            }
        },
    )
