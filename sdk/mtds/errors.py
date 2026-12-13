"""Exceptions mirroring the edge error contract (docs/interfaces/errors.md)."""

import json


class MtdsError(Exception):
    """Any error from the API. Has .status, .code, .message, .request_id."""

    def __init__(self, status, code, message, request_id=None):
        detail = f" (request_id={request_id})" if request_id else ""
        super().__init__(f"{status} {code}: {message}{detail}")
        self.status = status
        self.code = code
        self.message = message
        self.request_id = request_id


class LoginError(MtdsError):
    """Cognito rejected the login or refresh."""


class InvalidRequestError(MtdsError):
    """400: the request body failed validation."""


class AuthError(MtdsError):
    """401: missing, invalid or expired token."""


class ForbiddenError(MtdsError):
    """403: tenant not active, route not allowed, or tenant not provisioned."""


class NotFoundError(MtdsError):
    """404: unknown route."""


class ThrottledError(MtdsError):
    """429 THROTTLED: over the tenant's rate limit (retried automatically)."""


class QuotaExceededError(MtdsError):
    """429 QUOTA_EXCEEDED: daily quota used up (not retried)."""


class UnavailableError(MtdsError):
    """503 or network failure (retried automatically)."""


class ServerError(MtdsError):
    """Other 5xx."""


_BY_STATUS = {
    400: InvalidRequestError,
    401: AuthError,
    403: ForbiddenError,
    404: NotFoundError,
    429: ThrottledError,
    503: UnavailableError,
}


def from_response(status, raw):
    try:
        err = json.loads(raw or b"{}").get("error") or {}
    except (ValueError, AttributeError):
        err = {}
    code = err.get("code") or f"HTTP_{status}"
    message = err.get("message") or (raw or b"").decode(errors="replace")[:200]
    if status == 429 and code == "QUOTA_EXCEEDED":
        cls = QuotaExceededError
    else:
        cls = _BY_STATUS.get(status) or (ServerError if status >= 500 else MtdsError)
    return cls(status, code, message, err.get("request_id"))
