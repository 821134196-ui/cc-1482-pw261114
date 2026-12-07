"""Simulated origin backends, each a real HTTP server on 127.0.0.1.

One backend holds the complete object ("A"); another holds only a synced
prefix/interval set ("B").  A backend serves *only* fully resident bytes and
only for explicitly named versions, so a proxy that pins a version can never
be silently handed bytes from a newer publish.

HTTP surface (per backend)
    GET  /files/<name>/manifest
    GET  /files/<name>?version=<vid>       with optional ``Range: bytes=a-b``
    GET  /healthz
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlsplit

from . import ranges as R
from .version import ObjectVersion

CHUNK_SIZE = 4096


class BackendError(Exception):
    def __init__(self, message: str, status: int = 500, **extra):
        super().__init__(message)
        self.message = message
        self.status = status
        self.extra = extra


class VersionUnavailable(BackendError):
    def __init__(self, version_id: str):
        super().__init__(f"version {version_id!r} not available", HTTPStatus.GONE, version_id=version_id)


class NotResident(BackendError):
    def __init__(self, version_id: str, start: int, end: int, coverage: List[Tuple[int, int]]):
        super().__init__(
            f"bytes {start}-{end} of {version_id} not resident on this backend",
            HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
            version_id=version_id,
            coverage=[list(r) for r in coverage],
        )


@dataclass
class HeldVersion:
    version: ObjectVersion
    data: bytes
    coverage: List[Tuple[int, int]]

    def resident(self, start: int, end: int) -> bool:
        return R.contains(self.coverage, start, end)


@dataclass
class BackendStore:
    """Mutable state of one backend; shared between HTTP handlers and tests."""

    backend_id: str
    name: str
    chunk_size: int = CHUNK_SIZE
    retain_versions: int = 2
    online: bool = True
    versions: Dict[str, HeldVersion] = field(default_factory=dict)
    current_id: Optional[str] = None
    reads: List[Tuple[str, int, int]] = field(default_factory=list)
    lock: threading.RLock = field(default_factory=threading.RLock)

    # -- publication -------------------------------------------------------
    def publish(self, version_id: str, data: bytes, coverage: Optional[List[Tuple[int, int]]] = None,
                *, make_current: bool = True) -> ObjectVersion:
        if not version_id or "/" in version_id:
            raise ValueError("bad version id")
        version = ObjectVersion.create(version_id, data)
        cov = R.normalize(coverage if coverage is not None else [(0, len(data))], len(data))
        with self.lock:
            if version_id in self.versions:
                raise ValueError(f"version {version_id} already published")
            self.versions[version_id] = HeldVersion(version=version, data=bytes(data), coverage=cov)
            if make_current:
                self.current_id = version_id
            self._gc()
            return version

    def publish_from_bytes(self, version_id: str, data: bytes, **kw) -> ObjectVersion:
        return self.publish(version_id, data, **kw)

    def mark_coverage(self, version_id: str, coverage: List[Tuple[int, int]]) -> None:
        with self.lock:
            held = self._held(version_id)
            held.coverage = R.normalize(coverage, held.version.size)

    def set_online(self, online: bool) -> None:
        with self.lock:
            self.online = online

    def _gc(self) -> None:
        # Keep the current version plus ``retain_versions-1`` older ones.
        ids = [vid for vid in self.versions if vid != self.current_id]
        keep_extra = max(0, self.retain_versions - 1)
        while len(ids) > keep_extra:
            self.versions.pop(ids.pop(0), None)

    def _held(self, version_id: str) -> HeldVersion:
        held = self.versions.get(version_id)
        if held is None:
            raise VersionUnavailable(version_id)
        return held

    # -- reads -------------------------------------------------------------
    def manifest(self, version_id: Optional[str] = None) -> dict:
        with self.lock:
            target = version_id or self.current_id
            if target is None:
                raise BackendError("no published version", HTTPStatus.SERVICE_UNAVAILABLE)
            held = self._held(target)
            indices = R.resident_chunk_indices(held.coverage, self.chunk_size, held.version.size)
            hashes: List[Optional[str]] = []
            for index in range(R.chunk_count(held.version.size, self.chunk_size)):
                start, end = R.chunk_span(index, self.chunk_size, held.version.size)
                hashes.append(hashlib.sha256(held.data[start:end]).hexdigest())
            return {
                "backend_id": self.backend_id,
                "name": self.name,
                "current": self.current_id,
                "version": held.version.version_id,
                "size": held.version.size,
                "sha256": held.version.sha256,
                "chunk_size": self.chunk_size,
                "coverage": [list(r) for r in held.coverage],
                "chunks": indices,
                "chunk_sha256": hashes,
                "versions": sorted(self.versions),
                "online": self.online,
            }

    def read(self, version_id: str, start: int, end: int) -> bytes:
        with self.lock:
            held = self._held(version_id)
            if not (0 <= start <= end <= held.version.size):
                raise BackendError("range out of bounds", HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
            if not held.resident(start, end):
                raise NotResident(version_id, start, end, held.coverage)
            self.reads.append((version_id, start, end))
            return held.data[start:end]

    def read_log(self) -> List[Tuple[str, int, int]]:
        with self.lock:
            return list(self.reads)


# ---------------------------------------------------------------------------
# HTTP plumbing
# ---------------------------------------------------------------------------


def _json_bytes(payload: dict, status: int) -> bytes:
    return json.dumps(payload, sort_keys=True).encode()


class BackendHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, store: BackendStore):
        self.store = store
        super().__init__(address, BackendHandler)


class BackendHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: BackendHTTPServer

    def log_message(self, fmt, *args):  # keep test output quiet
        pass

    # -- routing -----------------------------------------------------------
    def do_GET(self):  # noqa: N802
        try:
            self._dispatch()
        except BackendError as err:
            self._send_error(err)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _dispatch(self) -> None:
        store = self.server.store
        url = urlsplit(self.path)
        path = unquote(url.path)
        if path == "/healthz":
            return self._send_json({"ok": store.online, "backend_id": store.backend_id},
                                   HTTPStatus.OK if store.online else HTTPStatus.SERVICE_UNAVAILABLE)
        if not store.online:
            raise BackendError("backend offline", HTTPStatus.SERVICE_UNAVAILABLE)

        prefix = f"/files/{store.name}"
        if path == prefix + "/manifest":
            qs = parse_qs(url.query)
            version_id = (qs.get("version") or [None])[0]
            return self._send_json(store.manifest(version_id), HTTPStatus.OK)
        if path == prefix:
            qs = parse_qs(url.query)
            version_id = (qs.get("version") or [store.current_id])[0]
            return self._serve_range(version_id)
        raise BackendError("not found", HTTPStatus.NOT_FOUND)

    def _serve_range(self, version_id: Optional[str]) -> None:
        if not version_id:
            raise BackendError("no version", HTTPStatus.SERVICE_UNAVAILABLE)
        store = self.server.store
        held = store._held(version_id)
        size = held.version.size
        start, end = 0, size
        header = self.headers.get("Range")
        if header:
            unit, _, spec = header.partition("=")
            if unit.strip().lower() != "bytes" or "," in spec:
                raise BackendError("only single byte ranges are supported", HTTPStatus.BAD_REQUEST)
            a, b = spec.split("-", 1)
            if a.strip() == "":  # suffix range
                suffix = int(b)
                start, end = max(0, size - suffix), size
            else:
                start = int(a)
                end = size if b.strip() == "" else min(int(b) + 1, size)
                if start >= size or start >= end:
                    raise BackendError("range not satisfiable", HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE)
            partial = True
        else:
            partial = False

        body = store.read(version_id, start, end)
        self.send_response(HTTPStatus.PARTIAL_CONTENT if partial else HTTPStatus.OK)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("X-RP-Version", version_id)
        self.send_header("X-RP-Sha256", held.version.sha256)
        self.send_header("X-RP-Backend", store.backend_id)
        if partial:
            self.send_header("Content-Range", f"bytes {start}-{end - 1}/{size}")
        self.end_headers()
        self.wfile.write(body)

    # -- responses ---------------------------------------------------------
    def _send_json(self, payload: dict, status: int) -> None:
        body = _json_bytes(payload, status)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, err: BackendError) -> None:
        payload = {"error": err.message, **err.extra}
        body = _json_bytes(payload, err.status)
        try:
            self.send_response(err.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-RP-Error", err.__class__.__name__)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


def start_backend(store: BackendStore, host: str = "127.0.0.1", port: int = 0) -> BackendHTTPServer:
    server = BackendHTTPServer((host, port), store)
    thread = threading.Thread(target=server.serve_forever, name=f"backend-{store.backend_id}", daemon=True)
    thread.start()
    server.thread = thread  # type: ignore[attr-defined]
    return server


def stop_backend(server: BackendHTTPServer) -> None:
    """Stop accepting new connections and stop the serving thread now."""
    server.shutdown()       # unblocks serve_forever's poll
    server.server_close()   # closes the listening socket; port refuses connections
    thread = getattr(server, "thread", None)
    if thread is not None:
        thread.join(timeout=2)


def backend_url(server: BackendHTTPServer) -> str:
    host, port = server.server_address[:2]
    return f"http://{host}:{port}"


# ---------------------------------------------------------------------------
# Client used by the proxy (lives inside the coordinator process)
# ---------------------------------------------------------------------------


class BackendClient:
    """Tiny HTTP client for backend manifests and byte ranges."""

    def __init__(self, base_url: str, timeout: float = 2.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(self, path: str, headers: Optional[dict] = None) -> Tuple[int, dict, bytes]:
        import http.client
        from urllib.parse import urlsplit as up

        parts = up(self.base_url)
        conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=self.timeout)
        try:
            conn.request("GET", path, headers=headers or {})
            resp = conn.getresponse()
            body = resp.read()
            meta = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, meta, body
        finally:
            conn.close()

    def manifest(self, name: str, version_id: Optional[str] = None) -> dict:
        path = f"/files/{name}/manifest"
        if version_id:
            path += f"?version={version_id}"
        status, _, body = self._request(path)
        if status != 200:
            raise BackendError(f"manifest failed with HTTP {status}", status)
        return json.loads(body)

    def read_range(self, name: str, version_id: str, start: int, end: int) -> bytes:
        """Fetch exactly [start, end); raises BackendError on any mismatch."""
        status, meta, body = self._request(
            f"/files/{name}?version={version_id}",
            {"Range": f"bytes={start}-{end - 1}"},
        )
        if status != 206:
            raise BackendError(f"range fetch failed with HTTP {status}", status)
        if meta.get("x-rp-version") != version_id:
            raise BackendError("backend served an unexpected version", HTTPStatus.CONFLICT)
        cr = meta.get("content-range", "")
        try:
            unit, rest = cr.split(" ", 1)
            span, total = rest.split("/")
            a, b = span.split("-")
        except ValueError as exc:
            raise BackendError("bad Content-Range", 502) from exc
        if (int(a), int(b) + 1, int(total)) != (start, end, int(total)):
            raise BackendError("backend returned wrong byte range", 502)
        if len(body) != end - start:
            raise BackendError("short body from backend", 502)
        return body
