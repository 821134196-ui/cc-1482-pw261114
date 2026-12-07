"""Unit tests: interval algebra, manifests, versions, stores."""

from __future__ import annotations

import hashlib
import unittest

from rangeproxy import ranges as R
from rangeproxy.backends import BackendStore
from rangeproxy.manifest import ManifestError, merge_manifests
from rangeproxy.store import StoreError, VersionStore
from rangeproxy.version import ObjectVersion


class RangeAlgebra(unittest.TestCase):
    def test_normalize_merges_overlap_and_touching(self):
        self.assertEqual(R.normalize([(4, 8), (0, 4)]), [(0, 8)])
        self.assertEqual(R.normalize([(0, 5), (2, 9), (11, 12)]), [(0, 9), (11, 12)])

    def test_normalize_clips_and_drops_empty(self):
        self.assertEqual(R.normalize([(0, 5), (7, 7), (10, 99)], 20), [(0, 5), (10, 20)])

    def test_subtract_and_gaps(self):
        self.assertEqual(R.subtract([(0, 20)], [(5, 10), (15, 18)]),
                         [(0, 5), (10, 15), (18, 20)])
        self.assertEqual(R.gaps([(2, 4), (6, 9)], 12), [(0, 2), (4, 6), (9, 12)])

    def test_intersect(self):
        self.assertEqual(R.intersect([(0, 10), (20, 30)], [(5, 22)]), [(5, 10), (20, 22)])

    def test_chunks_touched_vs_resident(self):
        # Range [3,9) with chunk 4 touches chunks 0..2 but only chunk 1 is fully resident.
        self.assertEqual(R.chunk_indices([(3, 9)], 4, 20), [0, 1, 2])
        self.assertEqual(R.resident_chunk_indices([(3, 9)], 4, 20), [1])

    def test_last_chunk_is_short(self):
        self.assertEqual(R.chunk_count(10, 4), 3)
        self.assertEqual(R.chunk_span(2, 4, 10), (8, 10))

    def test_parse_roundtrip(self):
        parsed = R.parse("0-4, 8-12")
        self.assertEqual(R.to_str(parsed), "0-4,8-12")

    def test_reversed_range_rejected(self):
        with self.assertRaises(R.RangeError):
            R.normalize([(5, 1)])

    def test_contains(self):
        self.assertTrue(R.contains([(0, 8)], 2, 8))
        self.assertFalse(R.contains([(0, 8)], 2, 9))


class VersionAndManifest(unittest.TestCase):
    def _manifest(self, backend_id, version, data, chunk_size, chunks, *, chunk_sha=None, sha=None):
        hashes = []
        for index in range(R.chunk_count(len(data), chunk_size)):
            start, end = R.chunk_span(index, chunk_size, len(data))
            hashes.append(hashlib.sha256(data[start:end]).hexdigest())
        return {
            "backend_id": backend_id,
            "name": "f",
            "current": version,
            "version": version,
            "size": len(data),
            "sha256": sha or hashlib.sha256(data).hexdigest(),
            "chunk_size": chunk_size,
            "coverage": [[0, len(data)]],
            "chunks": chunks,
            "chunk_sha256": chunk_sha or hashes,
            "versions": [version],
            "online": True,
        }

    def test_merge_unions_backends(self):
        data = bytes(range(12))
        a = self._manifest("A", "v1", data, 4, [0, 1])
        b = self._manifest("B", "v1", data, 4, [1, 2])
        merged = merge_manifests("f", [a, b])
        self.assertEqual(sorted(merged.chunk_sha256), [0, 1, 2])
        self.assertEqual(merged.resident_backends(0), ["A"])
        self.assertEqual(merged.resident_backends(1), ["A", "B"])

    def test_merge_rejects_mixed_versions(self):
        data = bytes(range(12))
        with self.assertRaises(ManifestError):
            merge_manifests("f", [self._manifest("A", "v1", data, 4, [0]),
                                 self._manifest("B", "v2", data, 4, [0])])

    def test_merge_rejects_pinned_mismatch(self):
        data = bytes(range(12))
        with self.assertRaises(ManifestError):
            merge_manifests("f", [self._manifest("A", "v1", data, 4, [0])], pinned_version="v9")

    def test_merge_rejects_conflicting_chunk_digests(self):
        data = bytes(range(12))
        a = self._manifest("A", "v1", data, 4, [0])
        b = self._manifest("B", "v1", data, 4, [0], chunk_sha=["deadbeef" * 4] * 3)
        with self.assertRaises(ManifestError):
            merge_manifests("f", [a, b])

    def test_merge_rejects_short_digest_list(self):
        data = bytes(range(12))
        a = self._manifest("A", "v1", data, 4, [0])
        a["chunk_sha256"] = a["chunk_sha256"][:2]
        with self.assertRaises(ManifestError):
            merge_manifests("f", [a])

    def test_object_version_validation(self):
        with self.assertRaises(ValueError):
            ObjectVersion("v/1", 5, "0" * 64)
        with self.assertRaises(ValueError):
            ObjectVersion("v1", 5, "zz" * 32)


class VersionStoreChecks(unittest.TestCase):
    def test_digest_mismatch_refused(self):
        data = bytes(range(16))
        manifest = merge_manifests("f", [VersionStoreTestHelpers.manifest("A", "v1", data, 8, [0, 1])])
        store = VersionStore(manifest)
        with self.assertRaises(StoreError):
            store.put(0, b"\xff" * 8, "evil")
        self.assertFalse(store.has(0))

    def test_put_idempotent_and_conflict_checked(self):
        data = bytes(range(16))
        manifest = merge_manifests("f", [VersionStoreTestHelpers.manifest("A", "v1", data, 8, [0, 1])])
        store = VersionStore(manifest)
        store.put(0, data[0:8], "A")
        store.put(0, data[0:8], "B")
        self.assertEqual(store.get(0).source, "A")

    def test_single_flight_leader_and_followers(self):
        manifest = merge_manifests("f", [VersionStoreTestHelpers.manifest("A", "v1", bytes(16), 8, [0, 1])])
        store = VersionStore(manifest)
        job1, leader1 = store.claim_job(0)
        job2, leader2 = store.claim_job(0)
        self.assertTrue(leader1)
        self.assertFalse(leader2)
        self.assertIs(job1, job2)
        store.finish_job(0)
        self.assertTrue(job1.event.is_set())


class VersionStoreTestHelpers:
    @staticmethod
    def manifest(backend_id, version, data, chunk_size, chunks):
        hashes = []
        for index in range(R.chunk_count(len(data), chunk_size)):
            start, end = R.chunk_span(index, chunk_size, len(data))
            hashes.append(hashlib.sha256(data[start:end]).hexdigest())
        return {
            "backend_id": backend_id, "name": "f", "current": version, "version": version,
            "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
            "chunk_size": chunk_size, "coverage": [[0, len(data)]],
            "chunks": chunks, "chunk_sha256": hashes, "versions": [version], "online": True,
        }


if __name__ == "__main__":
    unittest.main()
