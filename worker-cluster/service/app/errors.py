"""Error responses in the edge API's format: {"error": {"code", "message", "request_id"}}.

The edge reaches the router over a VPC link in HTTP_PROXY mode, which passes responses to
clients unchanged. So whatever the router returns, worker errors included, is exactly what
clients see, and both apps install these handlers.

request_id is the edge's X-Request-Id, so an error a client reports can be matched to the
edge access log. A request without one (a direct call inside the VPC) gets a fresh ID.
"""

import logging
import uuid

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

log = logging.getLogger("errors")

REQUEST_ID_HEADER = "X-Request-Id"

# Codes for errors the framework raises itself, whose detail is only a string.
_FRAMEWORK_CODES = {
    400: "INVALID_REQUEST",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    415: "UNSUPPORTED_MEDIA_TYPE",
}


def api_error(
    status: int, code: str, message: str, headers: dict[str, str] | None = None
) -> HTTPException:
    """Raise this from a route; the handler below renders it in the edge format."""
    return HTTPException(
        status_code=status, detail={"code": code, "message": message}, headers=headers
    )


def request_id(request: Request) -> str:
    """The edge's X-Request-Id, or one generated once per request and then reused."""
    rid = getattr(request.state, "request_id", None)
    if rid is None:
        rid = request.headers.get(REQUEST_ID_HEADER) or uuid.uuid4().hex
        request.state.request_id = rid
    return rid


def error_response(
    request: Request,
    status: int,
    code: str,
    message: str,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = {"error": {"code": code, "message": message, "request_id": request_id(request)}}
    return JSONResponse(status_code=status, content=body, headers=headers)


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        detail = exc.detail
        if isinstance(detail, dict) and "code" in detail:
            code, message = detail["code"], detail.get("message", "")
        else:
            code, message = _FRAMEWORK_CODES.get(exc.status_code, "ERROR"), str(detail)
        return error_response(request, exc.status_code, code, message, exc.headers)

    # FastAPI's default is 422 with a list of problems; the edge contract uses 400.
    @app.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError) -> JSONResponse:
        problems = exc.errors()
        first = problems[0] if problems else {}
        where = ".".join(str(part) for part in first.get("loc", ()))
        message = f"{where}: {first.get('msg', 'invalid request')}" if where else "invalid request"
        return error_response(request, 400, "INVALID_REQUEST", message)

    @app.exception_handler(Exception)
    async def unexpected(request: Request, exc: Exception) -> JSONResponse:
        log.error("unhandled error", exc_info=exc)
        return error_response(request, 500, "INTERNAL", "internal error")
