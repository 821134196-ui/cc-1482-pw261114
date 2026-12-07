"""Half-open byte interval algebra: [start, end).

Every range in this project is half-open.  ``normalize`` is the single
canonicalisation entry point: sort, merge touching/overlapping runs, drop
empty runs, and clip to the object size.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, List, Sequence, Tuple

ByteRange = Tuple[int, int]


class RangeError(ValueError):
    """Malformed or out-of-bounds interval."""


def _validate(r: Sequence[int]) -> ByteRange:
    if len(r) != 2:
        raise RangeError(f"range must have two endpoints, got {r!r}")
    start, end = int(r[0]), int(r[1])
    if start < 0 or end < 0:
        raise RangeError(f"negative endpoint in {r!r}")
    if start > end:
        raise RangeError(f"reversed interval {r!r}")
    return start, end


def normalize(ranges: Iterable[Sequence[int]], size: int | None = None) -> List[ByteRange]:
    """Return a sorted list of disjoint, non-touching ranges.

    Adjacent ranges are merged: [0,4) and [4,8) become [0,8), because a
    coalesced request must not contain a zero-length hole.
    """
    if size is not None and size < 0:
        raise RangeError("negative object size")
    cleaned: List[ByteRange] = []
    for raw in ranges:
        start, end = _validate(raw)
        if size is not None:
            start, end = min(start, size), min(end, size)
        if start < end:
            cleaned.append((start, end))
    cleaned.sort()
    merged: List[ByteRange] = []
    for start, end in cleaned:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def merge(ranges: Iterable[Sequence[int]]) -> List[ByteRange]:
    return normalize(ranges)


def intersect(a: Iterable[Sequence[int]], b: Iterable[Sequence[int]]) -> List[ByteRange]:
    """Set intersection of two range sets, normalized."""
    left = normalize(a)
    right = normalize(b)
    out: List[ByteRange] = []
    i = j = 0
    while i < len(left) and j < len(right):
        start = max(left[i][0], right[j][0])
        end = min(left[i][1], right[j][1])
        if start < end:
            out.append((start, end))
        if left[i][1] <= right[j][1]:
            i += 1
        else:
            j += 1
    return normalize(out)


def subtract(base: Iterable[Sequence[int]], cut: Iterable[Sequence[int]]) -> List[ByteRange]:
    """Return ``base - cut`` (normalized)."""
    result = normalize(base)
    for cstart, cend in normalize(cut):
        next_result: List[ByteRange] = []
        for start, end in result:
            if cend <= start or cstart >= end:
                next_result.append((start, end))
                continue
            if start < cstart:
                next_result.append((start, cstart))
            if cend < end:
                next_result.append((cend, end))
        result = normalize(next_result)
    return result


def gaps(covered: Iterable[Sequence[int]], size: int) -> List[ByteRange]:
    if size < 0:
        raise RangeError("negative object size")
    return subtract([(0, size)], covered)


def coverage(ranges: Iterable[Sequence[int]]) -> int:
    return sum(end - start for start, end in normalize(ranges))


def contains(covered: Iterable[Sequence[int]], start: int, end: int) -> bool:
    """True when [start, end) is wholly inside one merged run of ``covered``."""
    for rstart, rend in normalize(covered):
        if rstart <= start and end <= rend:
            return True
    return False


def chunk_indices(ranges: Iterable[Sequence[int]], chunk_size: int, size: int) -> List[int]:
    """Indices of every fixed-size chunk touched by any requested range.

    The final chunk may be shorter than ``chunk_size``.  This is "touched",
    not "fully covered": use ``resident_chunk_indices`` when the question is
    whether a backend can serve the whole chunk.
    """
    if chunk_size <= 0:
        raise RangeError("chunk_size must be positive")
    want = normalize(ranges, size)
    indices: List[int] = []
    for start, end in want:
        first = start // chunk_size
        last = (end - 1) // chunk_size
        indices.extend(range(first, last + 1))
    return sorted(set(indices))


def chunk_count(size: int, chunk_size: int) -> int:
    if chunk_size <= 0:
        raise RangeError("chunk_size must be positive")
    return (size + chunk_size - 1) // chunk_size


def resident_chunk_indices(ranges: Iterable[Sequence[int]], chunk_size: int, size: int) -> List[int]:
    """Indices whose *entire* span lies inside the covered ranges."""
    cov = normalize(ranges, size)
    out: List[int] = []
    for index in range(chunk_count(size, chunk_size)):
        start, end = chunk_span(index, chunk_size, size)
        if contains(cov, start, end):
            out.append(index)
    return out


def resident_indices(ranges: Iterable[Sequence[int]], chunk_size: int, size: int) -> List[int]:
    """Alias kept for readability at call sites that talk about a mirror's map."""
    return resident_chunk_indices(ranges, chunk_size, size)


def chunk_span(index: int, chunk_size: int, size: int) -> ByteRange:
    start = index * chunk_size
    if start >= size:
        raise RangeError(f"chunk {index} starts beyond object size {size}")
    return start, min(start + chunk_size, size)


def contiguous_runs(indices: Iterable[int]) -> List[List[int]]:
    """Group sorted indices into runs of consecutive integers."""
    out: List[List[int]] = []
    for idx in sorted(set(indices)):
        if out and idx == out[-1][-1] + 1:
            out[-1].append(idx)
        else:
            out.append([idx])
    return out


def spans(indices: Iterable[int], chunk_size: int, size: int) -> List[ByteRange]:
    """Convert chunk indices into merged byte ranges."""
    return normalize((chunk_span(i, chunk_size, size) for i in indices), size)


def to_str(ranges: Iterable[Sequence[int]]) -> str:
    norm = normalize(ranges)
    if not norm:
        return "empty"
    return ",".join(f"{a}-{b}" for a, b in norm)


def parse(text: str) -> List[ByteRange]:
    """Parse ``a-b`` ranges (half-open), comma separated. Empty/whitespace -> []."""
    text = (text or "").strip()
    if not text or text == "empty":
        return []
    out: List[ByteRange] = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" not in part:
            raise RangeError(f"bad range {part!r}")
        a, b = part.split("-", 1)
        out.append(_validate((int(a), int(b))))
    return normalize(out)


def parse_http_ranges(spec: str) -> List[ByteRange]:
    """Parse an HTTP ``Range: bytes=`` spec *without* a known object size.

    ``a-b`` is inclusive.  Open-ended ``a-`` and suffix ``-n`` forms are kept
    as sentinels (``end=None`` / ``start=None``) so they stay meaningful until
    the pinned object size is known; ``materialize`` resolves them.
    """
    parts: List[ByteRange] = []
    for chunk in spec.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "-" not in chunk:
            raise RangeError(f"bad byte range {chunk!r}")
        left, right = chunk.split("-", 1)
        if left.strip() == "":
            suffix = int(right)
            if suffix <= 0:
                raise RangeError("suffix length must be positive")
            parts.append((None, suffix))            # type: ignore[arg-type]
        elif right.strip() == "":
            first = int(left)
            if first < 0:
                raise RangeError("negative start")
            parts.append((first, None))             # type: ignore[arg-type]
        else:
            first, last = int(left), int(right)
            if first < 0 or last < first:
                raise RangeError(f"bad interval {chunk!r}")
            parts.append((first, last + 1))
    if not parts:
        raise RangeError("empty range set")
    return parts                        # type: ignore[return-value]


def materialize(parts: Iterable[Sequence[int | None]], size: int) -> List[ByteRange]:
    """Resolve HTTP range sentinels against the (pinned) object size."""
    out: List[ByteRange] = []
    for item in parts:
        start, end = item
        if start is None:               # suffix range: last ``end`` bytes
            assert end is not None
            start, end = max(0, size - int(end)), size
        elif end is None:               # open-ended range
            start, end = int(start), size
        out.append((int(start), int(end)))
    return normalize(out, size)


def describe(indices: Iterable[int], chunk_size: int, size: int) -> str:
    return to_str(spans(indices, chunk_size, size))
