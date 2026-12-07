"""Immutable publications, version pinning, and backend selection."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

from . import ranges as R
from .backends import BackendClient, BackendError
from .manifest import ManifestError, VersionManifest, merge_manifests
from .store import StoreError, VersionStore
from .version import ObjectVersion


class NotReady(Exception):
    """No usable version can be pinned."""


@dataclass
class Publication:
    """One immutable generation: version identity + verified chunk digests."""

    version: ObjectVersion
    chunk_size: int
    chunk_sha256: Dict[int, str]
    generation: int = 0
    created_at: float = field(default_factory=time.time)

    def chunk_count(self) -> int:
        return R.chunk_count(self.version.size, self.chunk_size)

    def manifest_for(self, name: str) -> VersionManifest:
        return VersionManifest(
            name=name,
            version_id=self.version.version_id,
            size=self.version.size,
            sha256=self.version.sha256,
            chunk_size=self.chunk_size,
            chunk_sha256=dict(self.chunk_sha256),
        )


@dataclass
class Pin:
    """A frozen view of one publication taken at download start.

    ``clients`` is snapshotted too: a backend that appears or vanishes later
    cannot change which generation or which sources this download uses.
    """

    name: str
    publication: Publication
    manifest: VersionManifest
    store: VersionStore
    clients: Dict[str, BackendClient]
    pinned_at: float = field(default_factory=time.time)
    baseline: Dict[int, str] = field(default_factory=dict)
    fetched: Dict[int, str] = field(default_factory=dict)
    fetch_lock: threading.Lock = field(default_factory=threading.Lock)

    @property
    def version_id(self) -> str:
        return self.publication.version.version_id

    def local_at_pin(self, index: int) -> bool:
        return index in self.baseline

    def mark_fetched(self, index: int, source: str) -> None:
        with self.fetch_lock:
            self.fetched.setdefault(index, source)


class Registry:
    def __init__(self, name: str, disk_clients: Optional[Dict[str, BackendClient]] = None):
        self.name = name
        self._pubs: Dict[str, Publication] = {}
        self._stores: Dict[str, VersionStore] = {}
        self._disk_clients: Dict[str, BackendClient] = dict(disk_clients or {})
        self._lock = threading.RLock()

    def set_disk_clients(self, clients: Dict[str, BackendClient]) -> None:
        with self._lock:
            self._disk_clients = dict(clients)

    # -- publications ------------------------------------------------------
    def add_publication(self, pub: Publication) -> Publication:
        with self._lock:
            if pub.version.version_id in self._pubs:
                raise ValueError(f"version {pub.version.version_id} already published")
            self._pubs[pub.version.version_id] = pub
            return pub

    def publication(self, version_id: str) -> Publication:
        with self._lock:
            pub = self._pubs.get(version_id)
        if pub is None:
            raise NotReady(f"version {version_id} is unknown")
        return pub

    def newest(self) -> Publication:
        with self._lock:
            if not self._pubs:
                raise NotReady("no published version")
            return max(self._pubs.values(), key=lambda p: (p.generation, p.created_at))

    def all(self) -> List[Publication]:
        with self._lock:
            return sorted(self._pubs.values(), key=lambda p: (p.generation, p.created_at))

    def store(self, version_id: str) -> VersionStore:
        with self._lock:
            store = self._stores.get(version_id)
            if store is not None:
                return store
            pub = self._pubs.get(version_id)
            if pub is None:
                raise NotReady(f"version {version_id} is unknown")
            store = VersionStore(pub.manifest_for(self.name))
            self._stores[version_id] = store
            return store

    # -- pinning -----------------------------------------------------------
    def pin(self, clients: Dict[str, BackendClient], version_id: Optional[str] = None) -> Pin:
        """Freeze (publication, manifest, store, clients) atomically."""
        with self._lock:
            pub = self._pubs.get(version_id) if version_id else None
            if pub is None:
                if not self._pubs:
                    raise NotReady("no published version")
                if version_id:
                    raise NotReady(f"version {version_id} is unknown")
                pub = max(self._pubs.values(), key=lambda p: (p.generation, p.created_at))
            store = self.store(pub.version.version_id)

            manifests = []
            skipped = []
            for backend_id, client in clients.items():
                try:
                    manifests.append(client.manifest(self.name, pub.version.version_id))
                except (BackendError, OSError, ValueError) as exc:
                    skipped.append((backend_id, str(exc)))
            if not manifests and not clients:
                # Local-only mode (serve from a local file): no mirrors exist,
                # so the publication itself supplies identity and digests.
                with store._lock:
                    if not store.manifest.chunk_sha256:
                        store.manifest = pub.manifest_for(self.name)
                baseline = {index: chunk.source for index, chunk in store.snapshot().items()}
                return Pin(self.name, pub, store.manifest, store, {}, baseline=baseline)
            if not manifests:
                raise NotReady(f"no backend holds {pub.version.version_id}: {skipped}")

            merged = merge_manifests(
                self.name, manifests, pinned_version=pub.version.version_id, chunk_size=pub.chunk_size
            )
            if merged.sha256 != pub.version.sha256 or merged.size != pub.version.size:
                raise ManifestError("backend manifest disagrees with published version")
            # Backends may have stopped retaining chunks; the union covers what
            # the surviving mirrors actually hold.  Every digest must still
            # match the published truth -- conflicting digests already failed
            # inside merge_manifests.
            for index, sha in merged.chunk_sha256.items():
                if pub.chunk_sha256.get(index) != sha:
                    raise ManifestError(f"backend digest for chunk {index} disagrees with publication")
            self._seed_from_previous_versions(pub, store)
            with store._lock:
                if merged.chunk_sha256 and not store.manifest.chunk_sha256:
                    store.manifest = merged
            baseline = {index: chunk.source for index, chunk in store.snapshot().items()}
            return Pin(self.name, pub, merged, store, dict(clients), baseline=baseline)

    def seed_from_disks(self, pub: Publication,
                        mirrors: Dict[str, Sequence[Tuple[int, int]]]) -> int:
        """Prefill the local cache from a partially synced mirror.

        This is what makes "reuse existing content" possible before any
        request: ``mirrors`` maps backend id -> byte intervals that mirror
        actually holds for *this specific version*.  Only chunks wholly inside
        those intervals are copied, and each copy is verified against the
        publication's chunk digest inside ``VersionStore.put``.
        """
        store = self.store(pub.version.version_id)
        seeded = 0
        for backend_id, intervals in mirrors.items():
            client = self._disk_clients.get(backend_id)
            if client is None:
                continue
            for index in R.resident_indices(intervals, pub.chunk_size, pub.version.size):
                if store.has(index):
                    continue
                start, end = R.chunk_span(index, pub.chunk_size, pub.version.size)
                try:
                    data = client.read_range(self.name, pub.version.version_id, start, end)
                except (BackendError, OSError):
                    continue
                try:
                    store.put(index, data, source=f"mirror:{backend_id}")
                    seeded += 1
                except StoreError:
                    continue     # digest mismatch: leave the chunk absent
        if seeded:
            with store._lock:
                if not store.manifest.chunk_sha256:
                    store.manifest = pub.manifest_for(self.name)
        return seeded

    def _seed_from_previous_versions(self, pub: Publication, store: VersionStore) -> None:
        """Carry over *identical* chunks already cached for older versions.

        Keyed on the published chunk sha256 so reuse is content-addressed:
        a chunk is copied only when an older version cached exactly these
        bytes, never merely because it occupied the same offset.
        """
        if store.has_any():
            return
        with self._lock:
            others = sorted(
                [p for p in self._pubs.values() if p.version.version_id != pub.version.version_id],
                key=lambda p: (p.generation, p.created_at),
            )
        with store._lock:
            if store.has_any():
                return
            for other in others:
                other_store = self._stores.get(other.version.version_id)
                if other_store is None:
                    continue
                for index, chunk in other_store.snapshot().items():
                    if pub.chunk_sha256.get(index) != chunk.sha256:
                        continue
                    if store.has(index):
                        continue
                    start, end = R.chunk_span(index, pub.chunk_size, pub.version.size)
                    if len(chunk.data) != end - start:
                        continue
                    store.put(index, chunk.data, source=f"carryover:{other.version.version_id}")


# ---------------------------------------------------------------------------
# Backend selection
# ---------------------------------------------------------------------------


def choose_backend(
    manifest: VersionManifest,
    clients: Dict[str, BackendClient],
    index: int,
    *,
    exclude: Sequence[str] = (),
    prefer: Optional[str] = None,
) -> Optional[str]:
    """Pick a backend that can serve chunk ``index`` of the pinned version.

    Only backends the pinned manifest credited for this chunk are eligible.
    Preference: caller hint, then a backend also holding a neighbouring chunk,
    then lowest backend id (deterministic).
    """
    candidates = [b for b in manifest.resident_backends(index)
                  if b in clients and b not in exclude]
    if not candidates:
        return None
    if prefer in candidates:
        return prefer
    scored = []
    for backend_id in candidates:
        cov = manifest.coverage_of(backend_id)
        adjacent = False
        for neighbour in (index - 1, index + 1):
            if 0 <= neighbour < manifest.chunk_count:
                nstart, nend = R.chunk_span(neighbour, manifest.chunk_size, manifest.size)
                if R.contains(cov, nstart, nend):
                    adjacent = True
                    break
        scored.append((0 if adjacent else 1, backend_id))
    return sorted(scored)[0][1]


def fetch_chunk(pin: Pin, index: int) -> Tuple[str, str]:
    """Fetch + verify one chunk; returns (backend_id, sha256).

    Raises StoreError when every resident backend failed (offline, dropped the
    version, digest mismatch).  Never returns unverified bytes.
    """
    manifest, store = pin.manifest, pin.store
    start, end = R.chunk_span(index, manifest.chunk_size, manifest.size)
    if store.has(index):
        return "existing", store.get(index).sha256
    excluded: List[str] = []
    last_error: Optional[BaseException] = None
    while True:
        backend_id = choose_backend(manifest, pin.clients, index, exclude=excluded)
        if backend_id is None:
            raise StoreError(f"chunk {index} of {manifest.version_id} unavailable: {last_error or 'no backend'}")
        try:
            data = pin.clients[backend_id].read_range(pin.name, manifest.version_id, start, end)
            stored = store.put(index, data, source=backend_id)
            pin.mark_fetched(index, backend_id)
            return backend_id, stored.sha256
        except (BackendError, OSError, StoreError) as exc:
            last_error = exc
            excluded.append(backend_id)
