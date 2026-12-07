"""Local byte store and single-flight chunk jobs.

The store holds *verified* chunks for one immutable version.  A chunk is
inserted only after its sha256 matches the pinned manifest, so partially
written or corrupted data can never be served.  Concurrent requests for the
same missing chunk share one upstream fetch (single flight).
"""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from . import ranges as R
from .manifest import VersionManifest


class StoreError(Exception):
    pass


@dataclass
class StoredChunk:
    data: bytes
    sha256: str
    source: str            # "local-cache", "seed", or a backend id
    fetched_at: float


@dataclass
class Job:
    event: threading.Event = field(default_factory=threading.Event)
    done: bool = False
    failed: Optional[BaseException] = None


class VersionStore:
    """Chunks of exactly one version of one object."""

    def __init__(self, manifest: VersionManifest):
        self.manifest = manifest
        self._chunks: Dict[int, StoredChunk] = {}
        self._jobs: Dict[int, Job] = {}
        self._lock = threading.RLock()

    # -- inspection --------------------------------------------------------
    @property
    def version_id(self) -> str:
        return self.manifest.version_id

    def has(self, index: int) -> bool:
        with self._lock:
            return index in self._chunks

    def has_any(self) -> bool:
        with self._lock:
            return bool(self._chunks)

    def indices(self) -> List[int]:
        with self._lock:
            return sorted(self._chunks)

    def coverage(self) -> List[Tuple[int, int]]:
        with self._lock:
            return R.spans(self._chunks, self.manifest.chunk_size, self.manifest.size)

    def get(self, index: int) -> Optional[StoredChunk]:
        with self._lock:
            return self._chunks.get(index)

    def job(self, index: int) -> Optional[Job]:
        with self._lock:
            return self._jobs.get(index)

    def snapshot(self) -> Dict[int, StoredChunk]:
        with self._lock:
            return dict(self._chunks)

    # -- mutation ----------------------------------------------------------
    def put(self, index: int, data: bytes, source: str) -> StoredChunk:
        """Verify and store.  Raises StoreError on digest mismatch."""
        expected = self.manifest.chunk_sha256.get(index)
        start, end = R.chunk_span(index, self.manifest.chunk_size, self.manifest.size)
        if expected is None:
            raise StoreError(f"no manifest digest for chunk {index}")
        if len(data) != end - start:
            raise StoreError(f"chunk {index} length {len(data)} != {end - start}")
        digest = hashlib.sha256(data).hexdigest()
        if digest != expected:
            raise StoreError(f"chunk {index} digest mismatch (got {digest[:12]}...)")
        chunk = StoredChunk(data=bytes(data), sha256=digest, source=source, fetched_at=0.0)
        with self._lock:
            prior = self._chunks.get(index)
            if prior is not None:
                if prior.sha256 != digest:
                    raise StoreError(f"chunk {index} conflicts with stored data")
                return prior
            self._chunks[index] = chunk
            return chunk

    # -- single flight -----------------------------------------------------
    def claim_job(self, index: int) -> Tuple[Job, bool]:
        """Return (job, is_leader).  Followers wait on job.event."""
        with self._lock:
            if index in self._chunks:
                job = Job()
                job.done = True
                job.event.set()
                return job, False
            existing = self._jobs.get(index)
            if existing is not None:
                return existing, False
            job = Job()
            self._jobs[index] = job
            return job, True

    def finish_job(self, index: int, error: Optional[BaseException] = None) -> None:
        with self._lock:
            job = self._jobs.get(index)
            self._jobs.pop(index, None)
            if job is None:
                return
            job.failed = error
            job.done = error is None
            job.event.set()

    def require(self, index: int, initial: bool) -> StoredChunk:
        """After waiting, fetch the stored chunk or turn a failure into StoreError."""
        with self._lock:
            chunk = self._chunks.get(index)
        if chunk is not None:
            return chunk
        raise StoreError(f"chunk {index} unavailable{' upstream' if not initial else ''}")
