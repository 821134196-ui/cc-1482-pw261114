"""HTTP-level tests for the proxy front-end (real loopback sockets)."""

from __future__ import annotations

import http.client
import json
import random
import unittest
from urllib.parse import urlsplit

from rangeproxy.coordinator import Coordinator


def _req(url, path, headers=None):
    parts = urlsplit(url)
    conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=5)
    try:
        conn.request("GET", path, headers=headers or {})
        resp = conn.getresponse()
        body = resp.read()
        meta = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, meta, body
    finally:
        conn.close()


class ProxyHTTPTests(unittest.TestCase):
    SIZE = 40000

    @classmethod
    def setUpClass(cls):
        rng = random.Random(7)
        cls.v1 = bytes(rng.randrange(256) for _ in range(cls.SIZE))
        cls.v2 = cls.v1[:20000] + bytes(rng.randrange(256) for _ in range(cls.SIZE - 20000))

    def setUp(self):
        self.co = Coordinator("asset.bin")
        self.co.add_backend("A")
        self.co.add_backend("B")
        self.co.publish("v1", self.v1, full=["A"],
                        partial={"B": [(0, 16000), (20000, 28000), (32000, self.SIZE)]}, generation=1)
        self.url = self.co.start_proxy()

    def tearDown(self):
        self.co.stop()

    def test_manifest_and_health(self):
        status, _, body = _req(self.url, "/healthz")
        self.assertEqual(status, 200)
        status, _, body = _req(self.url, "/proxy/asset.bin/manifest")
        payload = json.loads(body)
        self.assertEqual(payload["version"], "v1")
        self.assertEqual(payload["size"], self.SIZE)

    def test_session_is_frozen_across_publish(self):
        status, _, body = _req(self.url, "/downloads")
        session = json.loads(body)
        self.assertEqual(session["version"], "v1")
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        status, meta, body = _req(self.url, f"/downloads/{session['session']}",
                                  {"Range": "bytes=0-999"})
        self.assertEqual(status, 206)
        self.assertEqual(meta["x-rp-version"], "v1")
        self.assertEqual(body, self.v1[0:1000])

    def test_newest_is_served_when_no_version_pinned(self):
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        status, meta, body = _req(self.url, "/proxy/asset.bin", {"Range": "bytes=0-999"})
        self.assertEqual(meta["x-rp-version"], "v2")
        self.assertEqual(body, self.v2[0:1000])

    def test_explicit_old_version(self):
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        status, meta, body = _req(self.url, "/proxy/asset.bin?version=v1",
                                  {"Range": "bytes=0-999"})
        self.assertEqual(meta["x-rp-version"], "v1")
        self.assertEqual(body, self.v1[0:1000])

    def test_suffix_and_open_ended_ranges(self):
        status, meta, body = _req(self.url, "/proxy/asset.bin", {"Range": "bytes=-500"})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.v1[-500:])
        self.assertEqual(meta["content-range"], f"bytes {self.SIZE - 500}-{self.SIZE - 1}/{self.SIZE}")
        status, meta, body = _req(self.url, "/proxy/asset.bin", {"Range": "bytes=1000-"})
        self.assertEqual(body, self.v1[1000:])

    def test_bad_and_unsatisfiable_ranges(self):
        # Start beyond EOF is unsatisfiable (RFC 7233 4.4).
        status, _, _ = _req(self.url, "/proxy/asset.bin", {"Range": "bytes=50000-60000"})
        self.assertEqual(status, 416)
        status, _, _ = _req(self.url, "/proxy/asset.bin", {"Range": "bytes=5-1"})
        self.assertEqual(status, 400)
        status, _, _ = _req(self.url, "/proxy/asset.bin")
        self.assertEqual(status, 400)

    def test_last_byte_is_clipped_not_rejected(self):
        # End beyond EOF is satisfiable; the body is clipped (RFC 7233 4.4).
        status, meta, body = _req(self.url, "/proxy/asset.bin", {"Range": "bytes=0-50000"})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.v1)
        self.assertEqual(meta["content-range"], f"bytes 0-{self.SIZE - 1}/{self.SIZE}")

    def test_unknown_version(self):
        status, _, body = _req(self.url, "/proxy/asset.bin?version=v9", {"Range": "bytes=0-1"})
        self.assertEqual(status, 410)

    def test_summary_counts_reuse(self):
        self.co.seed_from_mirror("v1", {"B": [(0, 16000), (20000, 28000), (32000, self.SIZE)]})
        # HTTP ranges are inclusive; bytes=0-8191 covers exactly chunks 0..1.
        status, meta, body = _req(self.url, "/proxy/asset.bin?version=v1",
                                  {"Range": "bytes=0-8191"})
        summary = json.loads(meta["x-rp-summary"])
        self.assertEqual(summary["reused_ranges"], "0-8192")
        self.assertEqual(summary["fetched_bytes"], 0)
        self.assertEqual(summary["fetch_by_backend"], {})
        self.assertEqual(body, self.v1[0:8192])

    def test_offline_mirror_mid_session(self):
        self.co.seed_from_mirror("v1", {"B": [(0, 16000), (20000, 28000), (32000, self.SIZE)]})
        session = json.loads(_req(self.url, "/downloads")[2])
        self.co.publish("v2", self.v2, full=["A"], generation=2)
        self.co.take_offline("B")
        status, meta, body = _req(self.url, f"/downloads/{session['session']}",
                                  {"Range": f"bytes=0-{self.SIZE - 1}"})
        self.assertEqual(status, 206)
        self.assertEqual(body, self.v1)
        self.assertEqual(meta["x-rp-version"], "v1")


if __name__ == "__main__":
    unittest.main()
