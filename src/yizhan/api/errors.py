"""Every error response has one shape (contracts section 3):
{"error": {"code": "...", "message": "..."}}"""

import logging

from aiokafka.errors import KafkaError
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import InterfaceError, OperationalError
from starlette.exceptions import HTTPException

logger = logging.getLogger(__name__)

# Codes for errors raised by the framework itself rather than by our code.
_FRAMEWORK_CODES = {404: "not_found", 405: "method_not_allowed"}


class ApiError(Exception):
    def __init__(
        self, status: int, code: str, message: str, headers: dict[str, str] | None = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.headers = headers


def not_found(resource: str) -> ApiError:
    """Also used for another tenant's resource, so IDs cannot be probed."""
    return ApiError(404, "not_found", f"{resource} not found")


def error_response(
    status: int, code: str, message: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": code, "message": message}}, status_code=status, headers=headers
    )


async def _api_error(request: Request, exc: ApiError) -> JSONResponse:
    return error_response(exc.status, exc.code, exc.message, exc.headers)


async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    first = exc.errors()[0]
    where = ".".join(str(part) for part in first["loc"] if part != "body")
    message = f"{where}: {first['msg']}" if where else first["msg"]
    return error_response(422, "validation_error", message)


async def _http_error(request: Request, exc: HTTPException) -> JSONResponse:
    code = _FRAMEWORK_CODES.get(exc.status_code, "bad_request")
    return error_response(exc.status_code, code, str(exc.detail), exc.headers)


async def _unavailable(request: Request, exc: Exception) -> JSONResponse:
    logger.error("A dependency is unavailable: %s", type(exc).__name__, exc_info=exc)
    return error_response(503, "unavailable", "A required dependency is unavailable")


async def _internal_error(request: Request, exc: Exception) -> JSONResponse:
    # The details go to the log, never to the client.
    return error_response(500, "internal_error", "Internal server error")


def register_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ApiError, _api_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.add_exception_handler(HTTPException, _http_error)
    # TimeoutError is a subclass of OSError.
    for unavailable in (OperationalError, InterfaceError, KafkaError, OSError):
        app.add_exception_handler(unavailable, _unavailable)
    app.add_exception_handler(Exception, _internal_error)
