"""Python client for the multi-tenant datastore edge API (ID-09)."""

from .client import Client
from .errors import (
    AuthError,
    ForbiddenError,
    InvalidRequestError,
    LoginError,
    MtdsError,
    NotFoundError,
    QuotaExceededError,
    ServerError,
    ThrottledError,
    UnavailableError,
)

__version__ = "0.1.0"
__all__ = [
    "AuthError",
    "Client",
    "ForbiddenError",
    "InvalidRequestError",
    "LoginError",
    "MtdsError",
    "NotFoundError",
    "QuotaExceededError",
    "ServerError",
    "ThrottledError",
    "UnavailableError",
]
