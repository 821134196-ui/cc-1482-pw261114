"""Range-request coalescing and version-pinned delivery.

``deliver`` resolves client ranges against a pin taken at download start.
Chunks already in the version store are reused; missing chunks are fetched
with single-flight de-duplication and verified against the pinned manifest.
A publish that happens mid-download creates a new publication and a new
store: this request never sees those bytes.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from . import ranges as R
from .errors import (
    BAD_REQUEST,
    E_NO_BACKEND,
    E_RANGE_INVALID,
    ProxyError,
    SERVICE_UNAVAILABLE,
)
from .registry import NotReady, Pin, fetch_chunk
from .store import StoreError


@dataclass
class ChunkOutcome:
    index: int
    source: str                 # backend id / mirror / carryover label
    sha256: str
    bytes: int
    existing: bool = False      # True: served from local cache someone else filled

    def as_dict(self) -> dict:
        return {"chunk": self.index, "source": self.source, "bytes": self.bytes,
                "reused": self.existing}


@dataclass
class Part:
    """One contiguous member of the requested range set."""

    start: int
    end: int
    data: bytes
    outcomes: List[ChunkOutcome] = field(default_factory=list)

    @property
    def content_range(self) -> str:
        return f"{self.start}-{self.end - 1}"


@dataclass
class Delivery:
    version_id: str
    size: int
    chunk_size: int
    parts: List[Part]

    @property
    def data(self) -> bytes:
        return b"".join(p.data for p in self.parts)

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.data).hexdigest()

    @property
    def outcomes(self) -> List[ChunkOutcome]:
        return [o for p in self.parts for o in p.outcomes]

    @property
    def reused_bytes(self) -> int:
        return self.summary()["reused_bytes"]

    @property
    def fetched_bytes(self) -> int:
        return self.summary()["fetched_bytes"]

    def summary(self) -> dict:
        reused = [o for o in self.outcomes if o.existing]
        fetched = [o for o in self.outcomes if not o.existing]
        requested = [(p.start, p.end) for p in self.parts]
        reused_spans = R.intersect(requested, R.spans((o.index for o in reused), self.chunk_size, self.size))
        fetched_spans = R.intersect(requested, R.spans((o.index for o in fetched), self.chunk_size, self.size))
        return {
            "version": self.version_id,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "sha256": self.sha256,
            "bytes": len(self.data),
            "requested": R.to_str(requested),
            "reused_bytes": R.coverage(reused_spans),
            "fetched_bytes": R.coverage(fetched_spans),
            "reused_chunks": sorted(o.index for o in reused),
            "fetched_chunks": sorted(o.index for o in fetched),
            "reused_ranges": R.to_str(reused_spans),
            "fetched_ranges": R.to_str(fetched_spans),
            "reuse_by_source": _group_sources(reused),
            "fetch_by_backend": _group_sources(fetched),
            "per_chunk": [o.as_dict() for o in self.outcomes],
        }


def _group_sources(outcomes: Sequence[ChunkOutcome]) -> Dict[str, int]:
    groups: Dict[str, List[int]] = {}
    for o in outcomes:
        groups.setdefault(o.source, []).append(o.index)
    return {source: len(indices) for source, indices in sorted(groups.items())}


class DeliveryService:
    def __init__(self, registry, clients: Dict[str, object], wait_timeout: float = 30.0):
        self.registry = registry
        self.clients = clients
        self.wait_timeout = wait_timeout

    # ------------------------------------------------------------------
    def pin(self, version_id: Optional[str] = None, clients: Optional[Dict] = None) -> Pin:
        return self.registry.pin(clients if clients is not None else self.clients, version_id)

    def deliver(
        self,
        ranges: Sequence[Sequence[int]],
        *,
        pin: Optional[Pin] = None,
        version_id: Optional[str] = None,
        clients: Optional[Dict] = None,
    ) -> Delivery:
        """Serve requested ranges from the pinned version.

        Delivery covers exactly the requested intervals; chunk granularity
        stays internal.
        """
        pin = pin or self.pin(version_id, clients)
        required = R.normalize(ranges, pin.manifest.size)
        if not required:
            raise ProxyError(BAD_REQUEST, E_RANGE_INVALID, "at least one non-empty range is required")
        indices = sorted({i for start, end in required
                          for i in R.chunk_indices([(start, end)], pin.manifest.chunk_size, pin.manifest.size)})

        # Chunks already local when this request begins are reuse, including
        # ones a concurrent reader just filled: this request issues no upstream
        # fetch for them.
        before = {i: pin.store.has(i) for i in indices}

        self._ensure(pin, indices)
        parts: List[Part] = []
        for start, end in required:
            outcomes = self._outcomes(pin, start, end, before)
            parts.append(Part(start, end, self._read(pin, start, end), outcomes))
        return Delivery(pin.version_id, pin.manifest.size, pin.manifest.chunk_size, parts)

    # ------------------------------------------------------------------
    def _ensure(self, pin: Pin, indices: Iterable[int]) -> None:
        leaders: List[Tuple[int, object]] = []
        for index in indices:
            if pin.store.has(index):
                continue
            job, is_leader = pin.store.claim_job(index)
            if is_leader:
                leaders.append((index, job))
        for index, job in leaders:
            try:
                fetch_chunk(pin, index)
                pin.store.finish_job(index)
            except StoreError as exc:
                pin.store.finish_job(index, exc)
        for index in indices:
            if pin.store.has(index):
                continue
            job = pin.store.job(index)
            if job is None:
                raise ProxyError(SERVICE_UNAVAILABLE, E_NO_BACKEND,
                                 f"chunk {index} of {pin.version_id} is unavailable")
            if not job.event.wait(self.wait_timeout):
                raise ProxyError(SERVICE_UNAVAILABLE, E_NO_BACKEND,
                                 f"timed out waiting for chunk {index} of {pin.version_id}")
            if job.failed is not None:
                raise ProxyError(SERVICE_UNAVAILABLE, E_NO_BACKEND,
                                 f"chunk {index} of {pin.version_id} failed: {job.failed}")

    def _read(self, pin: Pin, start: int, end: int) -> bytes:
        pieces = []
        for index in R.chunk_indices([(start, end)], pin.manifest.chunk_size, pin.manifest.size):
            cstart, cend = R.chunk_span(index, pin.manifest.chunk_size, pin.manifest.size)
            stored = pin.store.get(index)
            if stored is None:  # pragma: no cover - _ensure guarantees presence
                raise ProxyError(SERVICE_UNAVAILABLE, E_NO_BACKEND, f"chunk {index} disappeared")
            lo = max(start, cstart) - cstart
            hi = min(end, cend) - cstart
            pieces.append(stored.data[lo:hi])
        return b"".join(pieces)

    def _outcomes(self, pin: Pin, start: int, end: int,
                  before: Dict[int, bool]) -> List[ChunkOutcome]:
        out = []
        for index in R.chunk_indices([(start, end)], pin.manifest.chunk_size, pin.manifest.size):
            stored = pin.store.get(index)
            if stored is None:  # pragma: no cover - _ensure guarantees presence
                raise ProxyError(SERVICE_UNAVAILABLE, E_NO_BACKEND, f"chunk {index} disappeared")
            cstart, cend = R.chunk_span(index, pin.manifest.chunk_size, pin.manifest.size)
            if before.get(index):
                source = stored.source
                existing = True
            else:
                pin.mark_fetched(index, stored.source)
                source = pin.fetched.get(index, stored.source)
                existing = False
            out.append(ChunkOutcome(index, source, stored.sha256, cend - cstart, existing))
        return out
