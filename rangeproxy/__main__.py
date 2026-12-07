"""
Range-download proxy: contracts and CLI.

Run the demo scenario:
    python3 -m rangeproxy.demo

Run the proxy front-end:
    python3 -m rangeproxy serve --dir ./files --name asset.bin --port 8080
"""

from __future__ import annotations

import argparse
import hashlib
import os
import sys
from typing import Sequence, Tuple

from . import ranges as R
from .delivery import Delivery, DeliveryService, Part
from .errors import ProxyError
from .registry import NotReady, Pin, Publication, Registry
from .store import StoreError
from .version import ObjectVersion

__all__ = [
    "R",
    "Delivery",
    "DeliveryService",
    "Part",
    "Pin",
    "Publication",
    "ProxyError",
    "NotReady",
    "Registry",
    "StoreError",
    "ObjectVersion",
    "serve",
]


def serve(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m rangeproxy serve")
    parser.add_argument("--name", required=True, help="object name exposed by the proxy")
    parser.add_argument("--version", default=None, help="version id (default: derived from content)")
    parser.add_argument("--file", required=True, help="local file to serve")
    parser.add_argument("--chunk-size", type=int, default=65536)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args(argv)

    if not os.path.isfile(args.file):
        parser.error(f"no such file: {args.file}")
    data = open(args.file, "rb").read()
    version_id = args.version or hashlib.sha256(data).hexdigest()[:12]

    registry = Registry(args.name)
    from .coordinator import publication_from_bytes
    pub = publication_from_bytes(version_id, data, args.chunk_size)
    registry.add_publication(pub)
    store = registry.store(version_id)
    for index in range(R.chunk_count(len(data), args.chunk_size)):
        start, end = R.chunk_span(index, args.chunk_size, len(data))
        store.put(index, data[start:end], source="local-file")

    service = DeliveryService(registry, {})
    from .proxy import start_proxy, proxy_url

    server = start_proxy(service, {}, args.name, host=args.host, port=args.port)
    print(f"serving {args.name} version={version_id} size={len(data)} chunk={args.chunk_size}")
    print(f"  GET {proxy_url(server)}/proxy/{args.name}/manifest")
    print(f"  GET {proxy_url(server)}/downloads            (open a pinned session)")
    print(f"  GET {proxy_url(server)}/proxy/{args.name}    with Range: bytes=...")
    try:
        server.thread.join()
    except KeyboardInterrupt:
        from .proxy import stop_proxy
        stop_proxy(server)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "serve":
        return serve(argv[1:])
    if argv and argv[0] == "demo":
        from .demo import main as demo_main
        return demo_main()
    from .demo import main as demo_main
    return demo_main()


if __name__ == "__main__":
    sys.exit(main())
