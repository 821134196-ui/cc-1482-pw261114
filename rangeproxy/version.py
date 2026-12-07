"""Version identity for immutable object generations.

A version is immutable once published.  Its identity is derived from the
content itself (sha256 of the whole file), so two backends holding a copy of
"v1" always describe the same bytes and a download can compare manifests
without trusting either backend's bookkeeping.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Iterable


class VersionError(ValueError):
    pass


def digest_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def digest_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


@dataclass(frozen=True)
class ObjectVersion:
    version_id: str          # opaque, stable, assigned at publish time
    size: int                # exact object length in bytes
    sha256: str              # lowercase hex sha256 of the full object

    def __post_init__(self) -> None:
        if not self.version_id or "/" in self.version_id or "\\" in self.version_id:
            raise VersionError(f"bad version id {self.version_id!r}")
        if self.size < 0:
            raise VersionError("negative size")
        if not self.sha256 or len(self.sha256) != 64:
            raise VersionError("sha256 must be 64 hex chars")
        try:
            int(self.sha256, 16)
        except ValueError as exc:
            raise VersionError("sha256 must be hex") from exc

    @classmethod
    def create(cls, version_id: str, data: bytes) -> "ObjectVersion":
        return cls(version_id, len(data), digest_bytes(data))

    @classmethod
    def from_file(cls, version_id: str, path: str) -> "ObjectVersion":
        import os

        return cls(version_id, os.path.getsize(path), digest_file(path))

    def allows(self, start: int, end: int) -> bool:
        return 0 <= start <= end <= self.size

    def clamp(self, start: int, end: int) -> tuple[int, int]:
        if start < 0 or end < 0 or start > end:
            raise VersionError(f"bad range {start}-{end}")
        return min(start, self.size), min(end, self.size)

    def key(self) -> tuple[str, str, int]:
        return (self.version_id, self.sha256, self.size)


def verify_chunks(version: ObjectVersion, chunks: Iterable[tuple[int, int, bytes]]) -> None:
    """Verify each chunk against its index-based sha256 (integrity, not version)."""
    for index, chunk_sha, data in chunks:
        if hashlib.sha256(data).hexdigest() != chunk_sha:
            raise VersionError(f"chunk {index} data does not match manifest digest")
