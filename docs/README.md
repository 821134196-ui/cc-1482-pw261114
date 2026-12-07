# Range-download proxy

A local range-serving proxy over two origin backends:

* **A** — holds the complete object, every version.
* **B** — holds only part of it (a few synced intervals).

Clients issue **concurrent, overlapping range reads**. A new version can be
published at any time; an in-flight download must keep reading the version it
started on. The proxy:

1. **merges ranges** — overlapping/adjacent client intervals are coalesced and
   mapped to fixed chunks;
2. **binds a version** — every download pins one immutable generation
   (`version id + whole-file sha256 + chunk digests`) at start; publishes
   create new stores and never mutate a pinned one;
3. **selects a backend per chunk** — only backends that reported the chunk
   for the *pinned* version are eligible; failed/offline ones are excluded and
   the chunk is retried elsewhere, then verified by sha256 before it is stored.

If a backend serves a different generation than the one requested, the
response is rejected (HTTP `X-RP-Version` mismatch), so a publish cannot bleed
into a running download.

## Layout

```
rangeproxy/
  ranges.py       half-open interval algebra, chunk mapping, HTTP range parsing
  version.py      ObjectVersion (version id, size, whole-file sha256)
  manifest.py     per-version chunk manifests; cross-backend merge + validation
  store.py        immutable-version chunk cache, digest-verified, single-flight
  registry.py     publications, atomic pinning, content-addressed carryover,
                  backend selection and chunk fetch/retry
  backends.py     real loopback HTTP origin servers ("A" full, "B" partial)
  delivery.py     range coalescing, pinned delivery, per-chunk reuse accounting
  proxy.py        client-facing HTTP proxy (per-request or per-session pin)
  coordinator.py  wiring: start backends/proxy, publish, seed, open downloads
  demo.py         the requested hostile scenario
  __main__.py     CLI: `demo` (default) or `serve`
```

## Run

```bash
# hostile scenario: v2 published + partial mirror B offline mid-download
python3 -m rangeproxy.demo

# serve one local file through the proxy
python3 -m rangeproxy serve --name asset.bin --file ./asset.bin --port 8080

# tests (stdlib unittest; no third-party deps)
python3 -m unittest discover -s tests
```

Proxy endpoints:

| method/path | meaning |
|---|---|
| `GET /proxy/<name>/manifest[?version=…]` | merged manifest + local cache state |
| `GET /proxy/<name>[?version=…]` + `Range: bytes=…` | one range, version pinned for the request |
| `GET /downloads[?version=…]` | open a session; pin is frozen for its lifetime |
| `GET /downloads/<sid>` + `Range: bytes=…` | read inside the frozen pin |
| `GET /downloads/<sid>/manifest` | what that session can serve |

Every range response carries `X-RP-Version`, `X-RP-Content-Sha256`, standard
`Content-Range`, and `X-RP-Summary` (JSON: requested/reused/fetched ranges,
per-chunk sources, and which backend supplied each fetched chunk).

## Scenario & result

`python3 -m rangeproxy.demo` (object 40 000 B, chunk 4 096 B):

1. v1 is published to A (full) and B (intervals `0-16000,20000-28000,32000-40000`).
2. B's synced chunks are copied into the local version cache (6 chunks,
   23 616 B) while B is reachable.
3. A download pins **v1**, before v2 exists.
4. **v2 is published** to A, then **B goes offline**.
5. Four concurrent overlapping reads run against the pin.

Result:

* every served part equals the v1 bytes; assembled sha256 is exactly v1's
  (`9f40faa79dcb76cf…`), not v2's;
* a full re-read afterwards is 100 % local cache, no upstream reads;
* **reused from existing content**: `0-12288, 20480-24576, 32768-40000`
  (23 616 B, seeded from B);
* **had to re-fetch**: `12288-20480, 24576-32768` (16 384 B, chunks 3–4 and
  6–7, all from A — the only mirror that still had v1).

Overlapping concurrent requests share chunk fetches (single flight), so the
union of fetched bytes is smaller than the per-client sum.

## Invariants enforced (and tested)

* `merge_manifests` rejects mixed versions, pinned-version mismatches,
  size/sha256 disagreement, wrong digest-list lengths, and same-version
  chunk-digest conflicts. It never blends generations.
* `VersionStore.put` refuses any chunk whose sha256 or length disagrees with
  the pinned manifest, so corruption never enters the cache.
* Cross-version reuse in the cache is keyed by **chunk digest**, never by
  offset: identical content is reused, changed content is not.
* Every download holds one `Pin` (publication + merged manifest + store +
  client set) captured atomically; new publishes create separate stores.
* Backend selection is restricted to chunks the pinned manifest credits to
  that backend; retries rotate through other eligible backends; a backend that
  is down is dropped from candidates, not silently substituted.
