"""ID-08 (unit): an expired but correctly signed token is rejected.

Cognito never issues an already-expired token, so the live suite can only send
expired tokens with a forged signature. This covers exp with a valid signature.
"""

import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from lambdas.authorizer.handler import Unauthorized, verify_token

ISSUER = "https://cognito-idp.us-east-2.amazonaws.com/us-east-2_TEST"


class _Jwks:
    def __init__(self, public_key):
        self._key = public_key

    def get_signing_key_from_jwt(self, token):
        return type("SigningKey", (), {"key": self._key})()


def _token(key, **claims):
    base = {"iss": ISSUER, "sub": "u1", "token_use": "access", "client_id": "c1",
            "tenant_id": "tenant-a", "iat": int(time.time()), "exp": int(time.time()) + 300}
    base.update(claims)
    return jwt.encode(base, key, algorithm="RS256", headers={"kid": "k1"})


def test_valid_token_passes():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    claims = verify_token(_token(key), jwks_client=_Jwks(key.public_key()), issuer=ISSUER, client_ids={"c1"})
    assert claims["tenant_id"] == "tenant-a"


def test_expired_token_rejected():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    past = int(time.time()) - 3600
    with pytest.raises((Unauthorized, jwt.PyJWTError)):
        verify_token(_token(key, iat=past - 3600, exp=past), jwks_client=_Jwks(key.public_key()),
                     issuer=ISSUER, client_ids={"c1"})
