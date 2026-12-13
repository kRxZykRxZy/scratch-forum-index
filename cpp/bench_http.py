"""Benchmark HTTP keepalive pool + compression vs fresh connections.

Local HTTP server only (no Scratch traffic): measures connection
count and time for N page fetches with a fresh connection each time
vs the shared pool, and wire bytes plain vs gzip.
"""
from __future__ import annotations

import gzip
import os
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.scraper import Fetcher  # noqa: E402

BODY = ("<html><body>" + "platformer coyote time " * 1000
        + "</body></html>").encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    connections = 0
    lock = threading.Lock()

    def setup(self):
        super().setup()
        # Production servers run TCP_NODELAY; without it the local
        # test server adds ~40ms Nagle/delayed-ACK per response.
        self.request.setsockopt(
            socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with Handler.lock:
            Handler.connections += 1

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path == "/gzip":
            body, encoding = gzip.compress(BODY), "gzip"
        else:
            body, encoding = BODY, None
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        if encoding:
            self.send_header("Content-Encoding", encoding)
        self.end_headers()
        self.wfile.write(body)


def main() -> int:
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{port}"
    try:
        Handler.connections = 0
        started = time.perf_counter()
        for _ in range(rounds):
            fetcher = Fetcher(100000, "bench", max_connections=1)
            fetcher.get(base + "/plain")
            fetcher.close()
        fresh = time.perf_counter() - started
        print(f"fresh connection each: {rounds} fetches, "
              f"{Handler.connections} connections, "
              f"{fresh / rounds * 1000:.2f} ms/fetch")

        Handler.connections = 0
        fetcher = Fetcher(100000, "bench", max_connections=8)
        fetcher.limiter._state.rps.value = 100000  # bench only
        started = time.perf_counter()
        for _ in range(rounds):
            fetcher.get(base + "/plain")
        pooled = time.perf_counter() - started
        print(f"pooled keepalive:      {rounds} fetches, "
              f"{Handler.connections} connections, "
              f"{pooled / rounds * 1000:.2f} ms/fetch, "
              f"stats={fetcher.stats()}")
        fetcher.close()

        fetcher = Fetcher(100000, "bench", max_connections=8)
        fetcher.limiter._state.rps.value = 100000  # bench only
        for _ in range(20):
            fetcher.get(base + "/gzip")
        stats = fetcher.stats()
        print(f"gzip wire bytes: {stats['compressed_bytes']} for "
              f"{stats['decoded_bytes']} decoded "
              f"({stats['decoded_bytes'] / stats['compressed_bytes']:.1f}x "
              "smaller)")
        fetcher.close()
    finally:
        server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
