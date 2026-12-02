"""ID-03: API Gateway TOKEN authorizer.

1. Verifies the Cognito access token (RS256 signature via cached JWKS, expiry,
   issuer, token_use == "access", client_id is one of our app clients).
2. Checks the tenant's status in the control-plane tenants table (cached 30 s)
   and denies anything that is not ACTIVE. Admins skip the tenant check.
3. Returns an IAM policy plus context {tenant_id, role, sub} for the backend.

Invalid/missing token -> 401 (raise "Unauthorized"); valid token but tenant not
ACTIVE -> 403 (Deny policy).
"""

import json
import os
import sys
import time

# In Lambda, third-party deps live in ./_vendor (built by `make edge-build`).
if os.environ.get("AWS_LAMBDA_FUNCTION_NAME"):
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "_vendor"))

import jwt  # noqa: E402

ACTIVE = "ACTIVE"
ADMIN = "admin"
TENANT_USER = "tenant_user"


class Unauthorized(Exception):
    """Token is missing, invalid, expired, forged or from an unknown client."""


def verify_token(token: str, *, jwks_client, issuer: str, client_ids: set) -> dict:
    try:
        signing_key = jwks_client.get_signing_key_from_jwt(token).key
        claims = jwt.decode(
            token,
            signing_key,
            algorithms=["RS256"],
            issuer=issuer,
            options={"require": ["exp", "iss", "sub"], "verify_aud": False},
        )
    except Exception as exc:  # any decode/signature/expiry problem
        raise Unauthorized(str(exc)) from exc

    if claims.get("token_use") != "access":
        raise Unauthorized("not an access token")
    if claims.get("client_id") not in client_ids:
        raise Unauthorized("unknown client")
    return claims


class StatusCache:
    """Caches tenant status lookups for ttl_seconds (default 30)."""

    def __init__(self, lookup, ttl_seconds: int = 30, clock=time.monotonic):
        self._lookup = lookup
        self._ttl = ttl_seconds
        self._clock = clock
        self._items = {}

    def get(self, tenant_id: str):
        now = self._clock()
        hit = self._items.get(tenant_id)
        if hit and hit[1] > now:
            return hit[0]
        status = self._lookup(tenant_id)
        self._items[tenant_id] = (status, now + self._ttl)
        return status


def decide(claims: dict, status_of) -> tuple:
    """Returns (allowed, context). Context values must be strings."""
    role = claims.get("role")
    tenant_id = claims.get("tenant_id") or ""
    sub = claims.get("sub", "")

    if role == ADMIN:
        return True, {"tenant_id": tenant_id, "role": ADMIN, "sub": sub}
    if role != TENANT_USER or not tenant_id:
        return False, {}
    if status_of(tenant_id) != ACTIVE:
        return False, {}
    return True, {"tenant_id": tenant_id, "role": TENANT_USER, "sub": sub}


DATA_ROUTES = ("POST/v1/query", "POST/v1/exec", "POST/v1/batch")

# ID-07: each tenant has an API Gateway usage plan + API key. With API key
# source = AUTHORIZER, the key comes from here, never from the client, so the
# value is an identifier, not a secret. Must match edge_api/tenant_usage.py.
USAGE_KEY_PREFIX = "mtds-usage-key-for-tenant-"


def usage_key_for(tenant_id: str) -> str:
    return USAGE_KEY_PREFIX + tenant_id


def build_policy(principal_id: str, effect: str, method_arn: str, context: dict, role: str = None) -> dict:
    # arn:aws:execute-api:region:acct:apiId/stage/METHOD/path -> .../apiId/stage
    base = "/".join(method_arn.split("/")[:2])
    statements = [{"Action": "execute-api:Invoke", "Effect": effect, "Resource": f"{base}/*"}]

    if effect == "Allow":
        if role == ADMIN:
            # Admins manage tenants; they never run tenant SQL.
            deny = [f"{base}/{route}" for route in DATA_ROUTES]
        else:
            # Tenant users can never reach admin routes.
            deny = [f"{base}/*/v1/admin/*"]
        statements.append({"Action": "execute-api:Invoke", "Effect": "Deny", "Resource": deny})

    policy = {
        "principalId": principal_id or "anonymous",
        "policyDocument": {"Version": "2012-10-17", "Statement": statements},
    }
    if context:
        policy["context"] = context
    if effect == "Allow" and role == "tenant_user" and (context or {}).get("tenant_id"):
        # ID-07: throttle/meter this request against the tenant's usage plan
        policy["usageIdentifierKey"] = usage_key_for(context["tenant_id"])
    return policy


# ---- Lambda runtime glue (lazy, so tests can import without AWS env) -------

_jwks_client = None
_status_cache = None


def _issuer() -> str:
    return (
        f"https://cognito-idp.{os.environ['AWS_REGION']}.amazonaws.com/"
        f"{os.environ['USER_POOL_ID']}"
    )


def _get_jwks_client():
    global _jwks_client
    if _jwks_client is None:
        _jwks_client = jwt.PyJWKClient(f"{_issuer()}/.well-known/jwks.json", cache_keys=True)
    return _jwks_client


def _get_status_cache():
    global _status_cache
    if _status_cache is None:
        import boto3

        table = boto3.resource("dynamodb").Table(os.environ["TENANTS_TABLE"])

        def lookup(tenant_id):
            item = table.get_item(
                Key={"tenant_id": tenant_id},
                ProjectionExpression="#s",
                ExpressionAttributeNames={"#s": "status"},
            ).get("Item")
            return (item or {}).get("status")

        _status_cache = StatusCache(
            lookup, ttl_seconds=int(os.environ.get("STATUS_CACHE_SECONDS", "30"))
        )
    return _status_cache


def lambda_handler(event, context):
    raw = event.get("authorizationToken") or ""
    token = raw[7:] if raw.lower().startswith("bearer ") else raw
    if not token:
        raise Exception("Unauthorized")  # API Gateway turns this into 401

    try:
        claims = verify_token(
            token,
            jwks_client=_get_jwks_client(),
            issuer=_issuer(),
            client_ids=set(os.environ["ALLOWED_CLIENT_IDS"].split(",")),
        )
    except Unauthorized as exc:
        print(json.dumps({"auth": "rejected", "reason": str(exc)}))
        raise Exception("Unauthorized")

    allowed, ctx = decide(claims, _get_status_cache().get)
    effect = "Allow" if allowed else "Deny"
    print(json.dumps({"auth": effect, "sub": claims.get("sub"), "tenant_id": claims.get("tenant_id")}))
    return build_policy(claims.get("sub"), effect, event["methodArn"], ctx, role=ctx.get("role"))
