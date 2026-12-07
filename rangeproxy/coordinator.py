"""Wiring for a local range-download proxy.

Starts two backends (A: full mirror, B: partially synced mirror), a proxy
front-end, and exposes publish/pin/download helpers used by the demo and the
tests.  Everything binds to 127.0.0.1 on ephemeral ports.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

from . import ranges as R
from .backends import (
    BackendClient,
    BackendHTTPServer,
    BackendStore,
    backend_url,
    start_backend,
    stop_backend,
)
from .delivery import DeliveryService
from .proxy import ProxyServer, proxy_url, start_proxy, stop_proxy
from .registry import NotReady, Publication, Registry
from .version import ObjectVersion

CHUNK = 4096


def publication_from_bytes(version_id: str, data: bytes, chunk_size: int = CHUNK,
                           generation: int = 0) -> Publication:
    chunks = {}
    for index in range(R.chunk_count(len(data), chunk_size)):
        start, end = R.chunk_span(index, chunk_size, len(data))
        chunks[index] = hashlib.sha256(data[start:end]).hexdigest()
    return Publication(ObjectVersion.create(version_id, data), chunk_size, chunks, generation)


@dataclass
class BackendHandle:
    store: BackendStore
    server: BackendHTTPServer
    client: BackendClient
    offline: bool = False

    @property
    def backend_id(self) -> str:
        return self.store.backend_id

    @property
    def url(self) -> str:
        return backend_url(self.server)

    def go_offline(self) -> None:
        stop_backend(self.server)


class Coordinator:
    def __init__(self, name: str, chunk_size: int = CHUNK):
        self.name = name
        self.chunk_size = chunk_size
        self.registry = Registry(name)
        self.backends: Dict[str, BackendHandle] = {}
        self._offline: Dict[str, BackendHandle] = {}
        self.service = DeliveryService(self.registry, {})
        self.proxy: Optional[ProxyServer] = None

    # -- lifecycle ---------------------------------------------------------
    def add_backend(self, backend_id: str) -> BackendHandle:
        store = BackendStore(backend_id, self.name, chunk_size=self.chunk_size)
        server = start_backend(store)
        handle = BackendHandle(store, server, BackendClient(backend_url(server)))
        self.backends[backend_id] = handle
        self._refresh_clients()
        return handle

    def _refresh_clients(self) -> None:
        self.service.clients = {b: h.client for b, h in self.backends.items()}
        self.registry.set_disk_clients({b: h.client for b, h in self.backends.items()})

    def online_clients(self) -> Dict[str, BackendClient]:
        return {b: h.client for b, h in self.backends.items() if h.store.online}

    def configured_mirrors(self) -> List[str]:
        return sorted(set(self.backends) | set(self._offline))

    def take_offline(self, backend_id: str) -> None:
        handle = self.backends.pop(backend_id)
        handle.store.set_online(False)
        handle.offline = True
        handle.go_offline()
        self._offline[backend_id] = handle
        self._refresh_clients()

    def start_proxy(self) -> str:
        self.proxy = start_proxy(self.service, self.clients_provider(), self.name)
        return proxy_url(self.proxy)

    def clients_provider(self):
        """Callable so the proxy pins against the live set at request time."""
        return lambda: self.online_clients()

    def stop(self) -> None:
        if self.proxy is not None:
            stop_proxy(self.proxy)
            self.proxy = None
        for handle in list(self.backends.values()):
            stop_backend(handle.server)

    # -- publication -------------------------------------------------------
    def publish(
        self,
        version_id: str,
        data: bytes,
        *,
        full: Sequence[str] = (),
        partial: Optional[Dict[str, Sequence[Tuple[int, int]]]] = None,
        generation: int = 0,
    ) -> Publication:
        """Publish to named backends.

        ``full`` mirrors receive the whole object; ``partial`` maps a backend
        id to the interval set it actually synced (bytes outside it are not
        served by that backend).
        """
        partial = partial or {}
        for backend_id in full:
            self.backends[backend_id].store.publish(version_id, data)
        for backend_id, coverage in partial.items():
            self.backends[backend_id].store.publish(version_id, data, coverage=list(coverage))
        pub = publication_from_bytes(version_id, data, self.chunk_size, generation)
        self.registry.add_publication(pub)
        self._refresh_clients()
        return pub

    def publish_only(self, version_id: str, data: bytes, generation: int = 0) -> Publication:
        """Register a publication nobody mirrors (used for negative tests)."""
        pub = publication_from_bytes(version_id, data, self.chunk_size, generation)
        self.registry.add_publication(pub)
        return pub

    def seed_from_mirror(self, version_id: str,
                         mirrors: Dict[str, Sequence[Tuple[int, int]]]) -> int:
        """Copy chunks an already-synced mirror holds into the local cache.

        Run this while the mirror is still reachable.  After it drops offline,
        those chunks remain available locally as "existing content" for every
        pinned download of that version.
        """
        pub = self.registry.publication(version_id)
        return self.registry.seed_from_disks(pub, mirrors)

    # -- downloads ---------------------------------------------------------
    def open_session(self, version_id: Optional[str] = None):
        """Pin one generation and return an object whose ``read`` uses that pin."""
        clients = self.online_clients()
        if self.configured_mirrors() and not clients:
            raise NotReady("all mirrors are offline")
        pin = self.registry.pin(clients, version_id)
        return PinnedDownload(self.service, pin)


class PinnedDownload:
    """Client-side view of one download: every read uses the same pin."""

    def __init__(self, service: DeliveryService, pin):
        self.service = service
        self.pin = pin

    @property
    def version(self) -> str:
        return self.pin.version_id

    @property
    def size(self) -> int:
        return self.pin.manifest.size

    @property
    def sha256(self) -> str:
        return self.pin.manifest.sha256

    def read(self, start: int, end: int):
        return self.service.deliver([(start, end)], pin=self.pin)
