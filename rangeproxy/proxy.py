"""A client-facing HTTP proxy process that owns the pin for each download.

Protocol
    GET /proxy/<name>/manifest?version=<vid>
    GET /proxy/<name>?version=<vid>          with ``Range: bytes=a-b``
    POST /downloads                          open a pinned session (see admin)
    GET /downloads                           open a pinned session via GET, for curl
    GET /downloads/<sid>/manifest
    GET /downloads/<sid>?range=a-b           read within the frozen pin
    GET /healthz

Range requests pin one version for their own duration.  A *download session*
pins at open time, so many concurrent, overlapping client reads all resolve
against one frozen generation even if a new version is published meanwhile.
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Optional
from urllib.parse import parse_qs, unquote, urlsplit

from . import ranges as R
from .errors import (
    E_NO_BACKEND,
    E_RANGE_INVALID,
    E_VERSION_MISMATCH,
    E_VERSION_UNAVAILABLE,
    E_SESSION_UNKNOWN,
    BAD_REQUEST,
    CONFLICT,
    GONE,
    NOT_FOUND,
    RANGE_UNSATISFIABLE,
    SERVICE_UNAVAILABLE,
    ProxyError,
)
from .manifest import ManifestError
from .registry import NotReady
from .store import StoreError


@dataclass
class Session:
    session_id: str
    pin: object
    created_at: float = field(default_factory=time.time)
    requests: int = 0
    delivered_bytes: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


class ProxyServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, service, clients, name: str):
        self.service = service
        # ``clients`` may be a mapping or a zero-arg callable returning the
        # currently-online set; the callable form lets mirrors drop out between
        # requests without the proxy caching a stale client list.
        self._clients = clients
        self.name = name
        self.sessions: Dict[str, Session] = {}
        self.sessions_lock = threading.Lock()
        super().__init__(address, ProxyHandler)

    @property
    def clients(self) -> dict:
        return self._clients() if callable(self._clients) else self._clients


def _json(payload: dict) -> bytes:
    return json.dumps(payload, sort_keys=True).encode()


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: ProxyServer

    def log_message(self, fmt, *args):
        pass

    # -- routing -----------------------------------------------------------
    def do_GET(self):  # noqa: N802
        url = urlsplit(self.path)
        path = unquote(url.path)
        if path != "/":
            path = path.rstrip("/")
        qs = parse_qs(url.query)
        try:
            if path == "/healthz":
                return self._send_json({"ok": True}, HTTPStatus.OK)
            parts = [p for p in path.split("/") if p]
            if parts == ["downloads"]:
                return self._open_session(qs)
            if parts == ["proxy", self.server.name, "manifest"]:
                return self._manifest(qs)
            if parts == ["proxy", self.server.name]:
                return self._range(qs)
            if len(parts) == 2 and parts[0] == "downloads":
                return self._session_range(parts[1], qs)
            if len(parts) == 3 and parts[0] == "downloads" and parts[2] == "manifest":
                return self._session_manifest(parts[1])
            raise ProxyError(NOT_FOUND, "not_found", f"no route for {path}")
        except ProxyError as err:
            self._send_error(err)
        except (BrokenPipeError, ConnectionResetError):
            pass

    # -- helpers -----------------------------------------------------------
    def _send_json(self, payload: dict, status: int, headers=None) -> None:
        body = _json(payload)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, err: ProxyError) -> None:
        body = _json(err.payload())
        try:
            self.send_response(err.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-RP-Error", err.code)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _version_param(self, qs) -> Optional[str]:
        return (qs.get("version") or [None])[0]

    def _pin_or_error(self, version_id: Optional[str]):
        try:
            return self.server.service.pin(version_id, self.server.clients)
        except NotReady as exc:
            raise ProxyError(GONE, E_VERSION_UNAVAILABLE, str(exc)) from exc
        except ManifestError as exc:
            raise ProxyError(CONFLICT, E_VERSION_MISMATCH, str(exc)) from exc

    def _manifest(self, qs) -> None:
        pin = self._pin_or_error(self._version_param(qs))
        self._send_json(
            {
                "name": self.server.name,
                "version": pin.version_id,
                "size": pin.manifest.size,
                "sha256": pin.manifest.sha256,
                "chunk_size": pin.manifest.chunk_size,
                "chunks": pin.store.indices(),
                "coverage": [list(r) for r in pin.store.coverage()],
                "sources": {b: {"coverage": [list(r) for r in pin.manifest.coverage_of(b)]}
                            for b in pin.manifest.sources.get(pin.version_id, {})},
            },
            HTTPStatus.OK,
        )

    def _ranges_from_request(self, qs) -> list:
        header = self.headers.get("Range") or (qs.get("range") or [None])[0]
        if header is None:
            raise ProxyError(BAD_REQUEST, E_RANGE_INVALID, "Range header required")
        unit, _, spec = header.partition("=")
        if unit.strip().lower() != "bytes" or not spec.strip():
            raise ProxyError(BAD_REQUEST, E_RANGE_INVALID, "only 'bytes' ranges are supported")
        try:
            return R.parse_http_ranges(spec)
        except ValueError as exc:
            raise ProxyError(BAD_REQUEST, E_RANGE_INVALID, str(exc)) from exc

    def _range(self, qs) -> None:
        version_id = self._version_param(qs)
        pin = self._pin_or_error(version_id)
        self._deliver(pin, self._ranges_from_request(qs), session=None)

    # -- sessions ----------------------------------------------------------
    def _open_session(self, qs) -> None:
        version_id = self._version_param(qs)
        pin = self._pin_or_error(version_id)
        session = Session(uuid.uuid4().hex, pin)
        with self.server.sessions_lock:
            self.server.sessions[session.session_id] = session
        self._send_json(
            {
                "session": session.session_id,
                "version": pin.version_id,
                "sha256": pin.manifest.sha256,
                "size": pin.manifest.size,
                "chunk_size": pin.manifest.chunk_size,
            },
            HTTPStatus.OK,
        )

    def _get_session(self, session_id: str) -> Session:
        with self.server.sessions_lock:
            session = self.server.sessions.get(session_id)
        if session is None:
            raise ProxyError(GONE, E_SESSION_UNKNOWN, f"unknown session {session_id}")
        return session

    def _session_manifest(self, session_id: str) -> None:
        session = self._get_session(session_id)
        pin = session.pin
        self._send_json(
            {
                "session": session_id,
                "version": pin.version_id,
                "size": pin.manifest.size,
                "sha256": pin.manifest.sha256,
                "chunk_size": pin.manifest.chunk_size,
                "chunks": pin.store.indices(),
                "coverage": [list(r) for r in pin.store.coverage()],
            },
            HTTPStatus.OK,
        )

    def _session_range(self, session_id: str, qs) -> None:
        session = self._get_session(session_id)
        self._deliver(session.pin, self._ranges_from_request(qs), session=session)

    # -- delivery ----------------------------------------------------------
    def _deliver(self, pin, ranges, session: Optional[Session]) -> None:
        resolved = R.materialize(ranges, pin.manifest.size)
        if not resolved:
            raise ProxyError(RANGE_UNSATISFIABLE, E_RANGE_INVALID, "range does not intersect the object")
        try:
            delivery = self.server.service.deliver(resolved, pin=pin)
        except ProxyError:
            raise
        except StoreError as exc:
            raise ProxyError(SERVICE_UNAVAILABLE, E_NO_BACKEND, str(exc)) from exc

        body = delivery.data
        headers = {
            "Content-Type": "application/octet-stream",
            "Accept-Ranges": "bytes",
            "X-RP-Version": delivery.version_id,
            "X-RP-Content-Sha256": delivery.sha256,
            "X-RP-Summary": json.dumps(delivery.summary(), sort_keys=True),
        }
        if len(delivery.parts) == 1:
            part = delivery.parts[0]
            headers["Content-Range"] = f"bytes {part.start}-{part.end - 1}/{delivery.size}"
        self.send_response(HTTPStatus.PARTIAL_CONTENT)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        if session is not None:
            with session.lock:
                session.requests += 1
                session.delivered_bytes += len(body)
        self.end_headers()
        self.wfile.write(body)


def start_proxy(service, clients, name: str, host: str = "127.0.0.1", port: int = 0) -> ProxyServer:
    server = ProxyServer((host, port), service, clients, name)
    thread = threading.Thread(target=server.serve_forever, name=f"proxy-{name}", daemon=True)
    thread.start()
    server.thread = thread  # type: ignore[attr-defined]
    return server


def stop_proxy(server: ProxyServer) -> None:
    server.shutdown()
    server.server_close()
    thread = getattr(server, "thread", None)
    if thread is not None:
        thread.join(timeout=2)


def proxy_url(server: ProxyServer) -> str:
    host, port = server.server_address[:2]
    return f"http://{host}:{port}"
