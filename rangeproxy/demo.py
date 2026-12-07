"""End-to-end demo: old backend drops offline while a new version is live.

Order of events (deliberately hostile):
  1. v1 is mirrored fully on A and partially on B.
  2. A warm-up download pins v1 and reads a subset -> local cache filled.
  3. The real download pins v1 (started before the publish).
  4. v2 is published to A and B drops offline.
  5. The pinned download continues with overlapping, concurrent range reads.
Every byte must still come from v1; locally cached chunks are reused, only
the rest is re-fetched (and from A, the sole surviving mirror).

Run:  python3 -m rangeproxy.demo
"""

from __future__ import annotations

import hashlib
import os
import random
import sys
import threading

from . import ranges as R
from .coordinator import Coordinator

CHUNK = 4096
SIZE = 40000


def make_versions(size: int) -> tuple[bytes, bytes]:
    """v1 and v2 share a prefix, so a naive offset-based cache would look
    reusable across versions -- tests prove we key on digest instead."""
    rng = random.Random(2024)
    v1 = bytes(rng.randrange(256) for _ in range(size))
    shared = v1[: size // 2]
    tail = bytes(rng.randrange(256) for _ in range(size - len(shared)))
    return v1, shared + tail


# Overlapping half-open reads; the overlaps are the interesting part because
# concurrent clients issue them at the same time.
PLAN = [
    (0, 14000),
    (10000, 22000),
    (18000, 30000),
    (26000, 40000),
]


def main() -> int:
    v1, v2 = make_versions(SIZE)
    co = Coordinator("asset.bin", chunk_size=CHUNK)
    try:
        co.add_backend("A")
        co.add_backend("B")
        b_synced = [(0, 16000), (20000, 28000), (32000, SIZE)]
        co.publish("v1", v1, full=["A"], partial={"B": b_synced}, generation=1)
        # 1) Warm local cache from mirror B while it is still reachable.  This
        #    is the set of content we can reuse without a single re-download.
        seeded = co.seed_from_mirror("v1", {"B": b_synced})
        cached_before = R.to_str(co.registry.store("v1").coverage())

        # 2) The real download pins v1 *before* v2 appears.
        dl = co.open_session(version_id="v1")
        pinned_local = R.to_str(dl.pin.store.coverage())
        pinned_bytes = R.coverage(dl.pin.store.coverage())
        pinned_sources = sorted({c.source.split(":")[0]
                                 for c in dl.pin.store.snapshot().values()})

        # 3) New version is published, then the old partial mirror dies.
        co.publish("v2", v2, full=["A"], generation=2)
        co.take_offline("B")

        # 4) Concurrent overlapping reads against the frozen pin.
        results: list = [None] * len(PLAN)
        errors: list = []

        def reader(slot: int, start: int, end: int) -> None:
            try:
                results[slot] = (dl.read(start, end), start, end)
            except Exception as exc:  # pragma: no cover - surfaced below
                errors.append((start, end, exc))

        threads = [threading.Thread(target=reader, args=(i, s, e)) for i, (s, e) in enumerate(PLAN)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            for start, end, exc in errors:
                print(f"FAILED {start}-{end}: {exc}")
            return 1

        # 5) Re-read the whole object from the same pin: must be pure cache.
        full = dl.read(0, SIZE)
        reread_again = dl.read(0, SIZE)

        assembled = b"".join(r.data for r, _, _ in results)
        exact = all(r.data == v1[s:e] for r, s, e in results)
        full_ok = full.data == v1
        pure_cache = full.reused_bytes == SIZE and full.fetched_bytes == 0
        stable = reread_again.data == full.data

        out_dir = os.environ.get("RP_DEMO_OUT", "/tmp/rangeproxy-demo")
        os.makedirs(out_dir, exist_ok=True)
        out_path = os.path.join(out_dir, "asset.v1.bin")
        with open(out_path, "wb") as fh:
            fh.write(full.data)

        print("=" * 78)
        print("range proxy demo -- v2 published, partial mirror B offline")
        print("=" * 78)
        print(f"object           {co.name}  size={SIZE}  chunk={CHUNK}")
        print(f"pinned version   {dl.version}  sha256={dl.sha256[:16]}...")
        print(f"newest published {co.registry.newest().version.version_id}  (must not leak)")
        print(f"mirrors          A=full, B={b_synced} (offline after publish of v2)")
        print(f"mirror B seeded  {seeded} chunks into local cache")
        print(f"reusable before  {cached_before}  ({pinned_bytes} bytes, src={pinned_sources})")
        print(f"concurrent plan  {R.to_str(PLAN)}")
        print(f"merged requests  {R.to_str(R.normalize(PLAN, SIZE))}")
        print()
        print(f"Version binding: matches v1={exact and full_ok}, differs from v2={full.data != v2}, "
              f"pinned={dl.version}, newest={co.registry.newest().version.version_id}")
        print(f"sha256(assembled) {hashlib.sha256(full.data).hexdigest()}")
        print()
        print("Per-request accounting (concurrent overlapping reads):")
        print(f"  {'range':>13} {'reused':>7} {'fetched':>7}  {'fetched-from':<12} {'reused-chunks'}")
        tot_reused = tot_fetched = 0
        for r, s, e in results:
            sm = r.summary()
            tot_reused += sm["reused_bytes"]
            tot_fetched += sm["fetched_bytes"]
            srcs = ",".join(f"{k}:{v}" for k, v in sm["fetch_by_backend"].items()) or "-"
            reused_idx = sm["reused_chunks"]
            shown = ",".join(map(str, reused_idx)) if reused_idx else "-"
            print(f"  {s:5d}-{e:<6d} {sm['reused_bytes']:7d} {sm['fetched_bytes']:7d}  {srcs:<12} {shown}")
        print()
        unique_fetched = sorted({o["chunk"] for r, _, _ in results for o in r.summary()["per_chunk"]
                                 if not o["reused"]})
        print("After the concurrent pass (single-flight over the same chunks):")
        print(f"  unique fetched chunks   {unique_fetched}  ({R.coverage(dl.pin.store.coverage())} bytes cached total)")
        print(f"  re-read is pure cache   {pure_cache}   stable {stable}")
        print()
        print("Summary")
        print(f"  chunk size            {CHUNK}")
        print(f"  reused from existing  {R.to_str(R.spans([i for i in dl.pin.store.indices() if i not in unique_fetched], CHUNK, SIZE))}  "
              f"({R.coverage(R.spans([i for i in dl.pin.store.indices() if i not in unique_fetched], CHUNK, SIZE))} bytes)")
        print(f"  had to re-fetch       {R.to_str(R.spans(unique_fetched, CHUNK, SIZE))}  "
              f"({R.coverage(R.spans(unique_fetched, CHUNK, SIZE))} bytes, from A)")
        print(f"  per-request sums      reused={tot_reused} fetched={tot_fetched} (overlap counted per client)")
        print(f"  sample written        {out_path}")
        return 0 if all([exact, full_ok, pure_cache, stable]) else 1
    finally:
        co.stop()


if __name__ == "__main__":
    sys.exit(main())
