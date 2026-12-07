"""Immutable per-version manifests and their safe merge.

A manifest is a *snapshot*: chunk digests are the union of what backends
actually held for one and the same version at discovery time.  Cyanide: a
chunk index is reusable from backend X only if X reported that chunk's digest
for the pinned version; digests from different versions are never merged.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence

from . import ranges as R
from .backends import BackendError


class ManifestError(Exception):
    pass


@dataclass(frozen=True)
class ChunkPlan:
    index: int
    start: int
    end: int
    sha256: str


@dataclass
class VersionManifest:
    name: str
    version_id: str
    size: int
    sha256: str
    chunk_size: int
    chunk_sha256: Dict[int, str] = field(default_factory=dict)
    # version_id -> {backend_id: {"coverage": [...], "chunks": [...]}}
    sources: Dict[str, Dict[str, dict]] = field(default_factory=dict)

    @property
    def chunk_count(self) -> int:
        return R.chunk_count(self.size, self.chunk_size)

    def plan(self, indices: Iterable[int]) -> List[ChunkPlan]:
        out = []
        for index in sorted(set(indices)):
            start, end = R.chunk_span(index, self.chunk_size, self.size)
            sha = self.chunk_sha256[index]
            out.append(ChunkPlan(index, start, end, sha))
        return out

    def resident_backends(self, index: int) -> List[str]:
        result = []
        for backend_id, info in self.sources.get(self.version_id, {}).items():
            if index in info.get("chunks", []):
                result.append(backend_id)
        return sorted(result)

    def coverage_of(self, backend_id: str) -> List[tuple]:
        info = self.sources.get(self.version_id, {}).get(backend_id, {})
        return [tuple(r) for r in info.get("coverage", [])]

    def require_complete(self) -> None:
        missing = [i for i in range(self.chunk_count) if i not in self.chunk_sha256]
        if missing:
            raise ManifestError(f"manifest for {self.version_id} lacks digests for chunks {missing}")

    def target_span(self, indices: Iterable[int]) -> tuple[int, int]:
        """Smallest byte span containing all requested chunks."""
        chosen = sorted(set(indices))
        if not chosen:
            return 0, 0
        start = R.chunk_span(chosen[0], self.chunk_size, self.size)[0]
        end = R.chunk_span(chosen[-1], self.chunk_size, self.size)[1]
        return start, end


def merge_manifests(
    name: str,
    manifests: Sequence[dict],
    pinned_version: Optional[str] = None,
    chunk_size: Optional[int] = None,
    name_seen: Optional[str] = None,
) -> VersionManifest:
    """Combine backend manifests for one object/version.

    Rules
    * All manifests must agree on version id, sha256 and size (for the
      pinned version).  A disagreement is a hard failure -- we never blend
      generations.
    * Every chunk digest must be consistent across backends.  Same version +
      same chunk + different digest means the backends' bookkeeping is
      corrupt, and we refuse to reuse it.
    * Only chunks explicitly listed in a backend's ``chunks`` are attributed
      to that backend; coverage lists are advisory.
    """
    if not manifests:
        raise ManifestError("no backend manifests available")
    versions = {m["version"] for m in manifests}
    if pinned_version is not None and versions != {pinned_version}:
        raise ManifestError(f"backends disagree with pinned version {pinned_version}: {sorted(versions)}")
    if len(versions) != 1:
        raise ManifestError(f"backends report different versions: {sorted(versions)}")
    (version,) = versions

    sizes = {int(m["size"]) for m in manifests}
    shas = {m["sha256"] for m in manifests}
    chunk_sizes = {int(m["chunk_size"]) for m in manifests}
    if len(sizes) != 1 or len(shas) != 1 or len(chunk_sizes) != 1:
        raise ManifestError("backends disagree on size/sha256/chunk_size for one version")
    size = next(iter(sizes))
    digest = next(iter(shas))
    cs = chunk_size or next(iter(chunk_sizes))

    expected_hash_len = R.chunk_count(size, cs)
    chunk_sha: Dict[int, str] = {}
    sources: Dict[str, Dict[str, dict]] = {version: {}}
    origin: Dict[int, str] = {}
    for m in manifests:
        backend_id = m["backend_id"]
        offered = {int(i) for i in m.get("chunks", [])}
        hashes = m.get("chunk_sha256") or []
        if len(hashes) != expected_hash_len:
            raise ManifestError(
                f"{backend_id} reported {len(hashes)} chunk digests, expected {expected_hash_len} for size {size}"
            )
        sources[version][backend_id] = {
            "coverage": m.get("coverage", []),
            "chunks": sorted(offered),
            "current": m.get("current"),
            "versions": m.get("versions", []),
        }
        for index in offered:
            sha = hashes[index]
            if index in chunk_sha and chunk_sha[index] != sha:
                raise ManifestError(
                    f"chunk {index} of {version} has conflicting digests "
                    f"({origin[index]} vs {backend_id})"
                )
            chunk_sha[index] = sha
            origin.setdefault(index, backend_id)
    return VersionManifest(
        name=name or (manifests[0].get("name") or name_seen or "object"),
        version_id=version,
        size=size,
        sha256=digest,
        chunk_size=cs,
        chunk_sha256=chunk_sha,
        sources=sources,
    )


def discover_manifests(clients: Dict[str, "object"], name: str) -> List[dict]:
    """Fetch manifests from every backend that answers; offline ones are skipped."""
    found = []
    errors = []
    for backend_id, client in clients.items():
        try:
            m = client.manifest(name)
        except (BackendError, OSError, ValueError) as exc:  # offline / broken
            errors.append((backend_id, str(exc)))
            continue
        if m.get("online", True):
            found.append(m)
        else:
            errors.append((backend_id, "reported offline"))
    if not found:
        raise ManifestError(f"no backend reachable: {errors}")
    return found
