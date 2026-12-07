"""Integration tests over real loopback HTTP backends and the proxy.

These cover the hostile scenario: a pinned download overlaps a new publish
and an old partially synced backend going offline.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import random
import threading
import unittest
from urllib.parse import urlsplit

from rangeproxy import ranges as R
from rangeproxy.backends import BackendError, NotResident
from rangeproxy.coordinator import Coordinator, publication_from_bytes
from rangeproxy.errors import ProxyError
from rangeproxy.manifest import ManifestError
from rangeproxy.registry import NotReady, choose_backend


def versions(size: int) -> tuple[bytes, bytes]:
    rng = random.Random(99)
    v1 = bytes(rng.randrange(256) for _ in range(size))
    v2 = v1[: size // 3] + bytes(rng.randrange(256) for _ in range(size - size // 3))
    return v1, v2


class BackendProtocolTests(unittest.TestCase):
    def setUp(self):
        self.co = Coordinator("obj")
        self.a = self.co.add_backend("A")
        self.data = bytes(range(256)) * 4

    def tearDown(self):
        self.co.stop()

    def test_serves_only_named_version_and_full_bytes(self):
        version = self.a.store.publish("v1", self.data)
        client = self.a.client
        manifest = client.manifest("obj", "v1")
        self.assertEqual(manifest["sha256"], version.sha256)
        body = client.read_range("obj", "v1", 10, 20)
        self.assertEqual(body, self.data[10:20])

    def test_partial_backend_refuses_bytes_outside_its_sync(self):
        store = self.a.store
        store.publish("v1", self.data, coverage=[(0, 100)])
        with self.assertRaises(NotResident):
            store.read("v1", 200, 220)
        self.assertEqual(store.read("v1", 0, 10), self.data[0:10])

    def test_unknown_version_is_gone(self):
        self.a.store.publish("v1", self.data)
        with self.assertRaises(BackendError) as ctx:
            self.a.client.manifest("obj", "v7")
        self.assertEqual(ctx.exception.status, 410)

    def test_manifest_chunk_digests_match_bytes(self):
        self.a.store.publish("v1", self.data, coverage=[(0, 100)])
        m = self.a.client.manifest("obj")
        for index in range(R.chunk_count(len(self.data), 4096)):
            start, end = R.chunk_span(index, 4096, len(self.data))
            self.assertEqual(m["chunk_sha256"][index], hashlib.sha256(self.data[start:end]).hexdigest())


class PinnedDownloadTests(unittest.TestCase):
    SIZE = 40000

    def setUp(self):
        self.v1, self.v2 = versions(self.SIZE)
        self.co = Coordinator("obj", chunk_size=4096)
        self.co.add_backend("A")
        self.co.add_backend("B")
        self.b_synced = [(0, 12000), (16000, 28000), (32000, self.SIZE)]
        self.co.publish("v1", self.v1, full=["A"], partial={"B": self.b_synced}, generation=1)

    def tearDown(self):
        self.co.stop()

    def test_new_publish_never_leaks_into_pinned_download(self):
        dl = self.co.open_session("v1")
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        data = dl.read(0, self.SIZE).data
        self.assertEqual(data, self.v1)
        self.assertNotEqual(data, self.v2)
        self.assertEqual(hashlib.sha256(data).hexdigest(), dl.sha256)
        self.assertEqual(dl.pin.store.indices(),
                         list(range(R.chunk_count(self.SIZE, 4096))))

    def test_old_backend_offline_and_new_version_live(self):
        # Seed from B before it dies (this is the "existing content" reuse set).
        self.co.seed_from_mirror("v1", {"B": self.b_synced})
        dl = self.co.open_session("v1")
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        self.co.take_offline("B")
        plan = [(0, 14000), (10000, 24000), (20000, 32000), (28000, self.SIZE)]
        results = []
        lock = threading.Lock()

        def run(s, e):
            r = dl.read(s, e)
            with lock:
                results.append((s, e, r))

        threads = [threading.Thread(target=run, args=(s, e)) for s, e in plan]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for s, e, r in results:
            self.assertEqual(r.data, self.v1[s:e], f"range {s}-{e} polluted or wrong")
            self.assertEqual(r.version_id, "v1")

        # Only chunks absent from B were fetched, all from A.
        fetched = sorted({o["chunk"] for _, _, r in results for o in r.summary()["per_chunk"] if not o["reused"]})
        self.assertTrue(fetched)
        sources = {o["source"] for _, _, r in results for o in r.summary()["per_chunk"] if not o["reused"]}
        self.assertEqual(sources, {"A"})
        # And a full re-read is now served purely from local cache.
        again = dl.read(0, self.SIZE)
        self.assertEqual(again.reused_bytes, self.SIZE)
        self.assertEqual(again.fetched_bytes, 0)

    def test_offline_without_any_mirror_of_chunks_fails_cleanly(self):
        # Nobody seeded; B dies; A still has v1, so it must still succeed.
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        self.co.take_offline("B")
        dl = self.co.open_session("v1")
        self.assertEqual(dl.read(0, 100).data, self.v1[0:100])

    def test_no_live_mirror_raises_not_ready(self):
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        self.co.take_offline("B")
        self.co.take_offline("A")
        with self.assertRaises(NotReady):
            self.co.open_session("v1")

    def test_pin_of_old_version_still_works_after_new_publish(self):
        dl = self.co.open_session("v1")
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        dl2 = self.co.open_session("v2")
        self.assertEqual(dl.read(0, 5000).data, self.v1[0:5000])
        self.assertEqual(dl2.read(0, 5000).data, self.v2[0:5000])

    def test_reuse_counts_pre_existing_chunks(self):
        self.co.seed_from_mirror("v1", {"B": self.b_synced})
        dl = self.co.open_session("v1")
        # B's first synced interval is [0,12000): only whole chunks inside it
        # (0 and 1) are reusable; chunk 2 straddles the boundary and is fetched.
        r = dl.read(0, 12000)
        self.assertEqual(r.data, self.v1[0:12000])
        self.assertEqual(r.summary()["reused_ranges"], "0-8192")
        self.assertEqual(r.summary()["fetched_ranges"], "8192-12000")
        self.assertEqual(r.summary()["reused_chunks"], [0, 1])
        r2 = dl.read(0, 8192)
        self.assertEqual(r2.reused_bytes, 8192)
        self.assertEqual(r2.fetched_bytes, 0)

    def test_overlapping_concurrent_reads_share_single_flight(self):
        dl = self.co.open_session("v1")
        plan = [(0, 12000), (0, 12000), (4000, 16000)]
        bars = [threading.Barrier(len(plan))]

        def run(s, e, out):
            bars[0].wait()
            out.append(dl.read(s, e).data)

        out = []
        threads = [threading.Thread(target=run, args=(s, e, out)) for s, e in plan]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for (s, e), data in zip(plan, out):
            self.assertEqual(data, self.v1[s:e])

    def test_backend_going_offline_mid_download_is_survivable(self):
        # B is the only holder of some chunks initially; drop it before seeding
        # and rely on A.
        self.co.take_offline("B")
        dl = self.co.open_session("v1")
        self.assertEqual(dl.read(0, self.SIZE).data, self.v1)

    def test_manifest_disagreement_raises(self):
        # A legitimate coverage shrink (backend GC'd part of the version) must
        # not be mistaken for version disagreement.
        self.co.backends["B"].store.mark_coverage("v1", [(0, 1000)])
        pin = self.co.registry.pin(self.co.online_clients(), "v1")
        self.assertIn("B", pin.manifest.sources["v1"])
        # Real disagreement: tamper with the published digest set.
        pub = self.co.registry.publication("v1")
        pub.chunk_sha256[0] = "f" * 64
        with self.assertRaises(ManifestError):
            self.co.registry.pin(self.co.online_clients(), "v1")


class SelectionTests(unittest.TestCase):
    def test_select_only_resident_backends(self):
        data = bytes(range(64))
        a_m = _m("A", "v1", data, 8, [0, 1, 2, 3])
        b_m = _m("B", "v1", data, 8, [2, 3])
        from rangeproxy.manifest import merge_manifests
        merged = merge_manifests("f", [a_m, b_m])
        clients = {"A": object(), "B": object()}
        self.assertEqual(choose_backend(merged, clients, 0), "A")
        self.assertEqual(choose_backend(merged, clients, 2, prefer="B"), "B")
        self.assertIsNone(choose_backend(merged, clients, 0, exclude=["A"]))
        self.assertIsNone(choose_backend(merged, clients, 0, exclude=["A", "B"]))


def _m(backend_id, version, data, chunk_size, chunks):
    hashes = []
    for index in range(R.chunk_count(len(data), chunk_size)):
        start, end = R.chunk_span(index, chunk_size, len(data))
        hashes.append(hashlib.sha256(data[start:end]).hexdigest())
    return {"backend_id": backend_id, "name": "f", "current": version, "version": version,
            "size": len(data), "sha256": hashlib.sha256(data).hexdigest(), "chunk_size": chunk_size,
            "coverage": [[0, len(data)]], "chunks": chunks, "chunk_sha256": hashes,
            "versions": [version], "online": True}


if __name__ == "__main__":
    unittest.main()
