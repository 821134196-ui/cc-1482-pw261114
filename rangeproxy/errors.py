"""Status codes and error payloads shared by the coordinator, proxy and admin."""

from __future__ import annotations

from http import HTTPStatus

OK = HTTPStatus.OK
PARTIAL = HTTPStatus.PARTIAL_CONTENT
BAD_REQUEST = HTTPStatus.BAD_REQUEST
NOT_FOUND = HTTPStatus.NOT_FOUND
CONFLICT = HTTPStatus.CONFLICT
GONE = HTTPStatus.GONE
RANGE_UNSATISFIABLE = HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE
SERVICE_UNAVAILABLE = HTTPStatus.SERVICE_UNAVAILABLE
INTERNAL = HTTPStatus.INTERNAL_SERVER_ERROR
BAD_GATEWAY = HTTPStatus.BAD_GATEWAY

# Domain-specific codes surfaced in the body's "error" field.
E_VERSION_MISMATCH = "version_mismatch"
E_VERSION_UNAVAILABLE = "version_unavailable"
E_RANGE_INVALID = "range_invalid"
E_NO_BACKEND = "no_backend"
E_DIGEST_MISMATCH = "digest_mismatch"
E_OFFLINE = "backend_offline"
E_SESSION_UNKNOWN = "session_unknown"
E_NOT_READY = "not_ready"


class ProxyError(Exception):
    def __init__(self, status: int, code: str, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra

    def payload(self) -> dict:
        return {"error": self.code, "message": self.message, **self.extra}
