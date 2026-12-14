"""HTTP pool/compression/redirect, pagination probe, prefetch tests."""
import gzip
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index import scraper as scraper_module
from forum_index.config import Config
from forum_index.db import Database
from forum_index.scraper import Fetcher, Scraper, topic_page_path

BODY = ("<html><body>" + "platformer " * 200 + "</body></html>")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    connections = 0
    active = 0
    max_active = 0
    lock = threading.Lock()

    def setup(self):
        super().setup()
        # Production servers run TCP_NODELAY; without it the local
        # test server adds ~40ms Nagle/delayed-ACK per response.
        self.request.setsockopt(
            socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with Handler.lock:
            Handler.connections += 1
            Handler.active += 1
            Handler.max_active = max(Handler.max_active, Handler.active)

    def finish(self):
        with Handler.lock:
            Handler.active -= 1
        super().finish()

    def log_message(self, *args):
        pass

    def _send(self, body, encoding=None, status=200, extra=None):
        if isinstance(body, str):
            body = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        if encoding:
            self.send_header("Content-Encoding", encoding)
        for name, value in (extra or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/gzip":
            self._send(gzip.compress(BODY.encode()), "gzip")
        elif self.path == "/deflate":
            self._send(zlib.compress(BODY.encode()), "deflate")
        elif self.path == "/br":
            import brotli
            self._send(brotli.compress(BODY.encode()), "br")
        elif self.path == "/redirect":
            self._send("", status=302, extra={"Location": "/plain"})
        elif self.path == "/slow":
            time.sleep(0.3)
            self._send(BODY)
        elif self.path == "/close-after":
            # Claim keep-alive, then close: client pools a dead
            # connection and must recover transparently.
            self._send(BODY, extra={"Connection": "keep-alive"})
            self.close_connection = True
        else:
            self._send(BODY)


class HttpPoolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(
            target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        with Handler.lock:
            Handler.connections = 0
            Handler.max_active = 0
        self.fetcher = Fetcher(1000, "test-agent", max_connections=4)
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self):
        self.fetcher.close()

    def test_keepalive_reuses_one_connection(self):
        for _ in range(10):
            self.assertEqual(self.fetcher.get(self.base + "/plain"),
                             BODY)
        stats = self.fetcher.stats()
        self.assertEqual(Handler.connections, 1)
        self.assertEqual(stats["connections_created"], 1)
        self.assertEqual(stats["connections_reused"], 9)
        self.assertEqual(stats["requests"], 10)

    def test_gzip_and_deflate(self):
        self.assertEqual(self.fetcher.get(self.base + "/gzip"), BODY)
        self.assertEqual(self.fetcher.get(self.base + "/deflate"), BODY)
        stats = self.fetcher.stats()
        self.assertLess(stats["compressed_bytes"],
                        stats["decoded_bytes"])
        self.assertEqual(stats["encodings"].get("gzip"), 1)
        self.assertEqual(stats["encodings"].get("deflate"), 1)

    @unittest.skipUnless(scraper_module._brotli is not None,
                         "brotli not installed")
    def test_brotli_when_available(self):
        self.assertIn("br", self.fetcher.stats()["accept_encoding"])
        self.assertEqual(self.fetcher.get(self.base + "/br"), BODY)

    def test_redirect_hop_uses_limiter(self):
        before = self.fetcher.limiter.total_grants
        self.assertEqual(self.fetcher.get(self.base + "/redirect"), BODY)
        self.assertEqual(self.fetcher.limiter.total_grants - before, 2)
        self.assertEqual(self.fetcher.stats()["redirects"], 1)

    def test_stale_pooled_connection_recovers(self):
        self.assertEqual(self.fetcher.get(self.base + "/close-after"),
                         BODY)
        time.sleep(0.05)
        self.assertEqual(self.fetcher.get(self.base + "/plain"), BODY)

    def test_pool_cap_bounds_connections(self):
        fetcher = Fetcher(1000, "test-agent", max_connections=2)
        try:
            threads = [threading.Thread(
                target=lambda: fetcher.get(self.base + "/slow"))
                for _ in range(6)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
            self.assertLessEqual(Handler.max_active, 2)
            self.assertEqual(fetcher.stats()["connections_created"], 2)
        finally:
            fetcher.close()


def sqlite_db(tmp):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 0
    db = Database(config)
    db.init_schema()
    return db


def make_scraper(db, get, workers=2):
    scraper = Scraper(db, cache=None, rps=50, workers=workers,
                      write_concurrency=1, queue_size=4,
                      log=lambda *a: None, processes=1)
    scraper.fetcher.get = get
    scraper.fetcher.limiter.interval = 0.001
    return scraper


class PaginationTests(unittest.TestCase):
    def test_default_is_verified_20(self):
        self.assertEqual(scraper_module.POSTS_PER_PAGE, 20)
        self.assertEqual(topic_page_path(9, 3),
                         "/discuss/topic/9/?page=3")
        self.assertEqual(topic_page_path(9, 3, 100, "per_page"),
                         "/discuss/topic/9/?page=3&per_page=100")

    def test_probe_reports_only_proven_parameter(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            seen = []

            def get(path):
                seen.append(path)
                return path

            def parse_posts(html, topic_id, category_id, page=1,
                            per_page=20, include_bbcode=True):
                count = 100 if "posts_per_page=100" in html else 20
                return [{"id": i} for i in range(count)]

            scraper = make_scraper(db, get)
            with mock.patch.object(scraper_module.parser,
                                   "parse_posts", parse_posts):
                result = scraper.probe_posts_per_page(42, 500)
            self.assertEqual(result["supported"], "posts_per_page")
            self.assertEqual(result["posts_returned"], 100)
            # Stops at the first proven parameter.
            self.assertEqual(len(seen), 2)
            db.close()

    def test_probe_no_support_keeps_20(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            scraper = make_scraper(db, lambda path: path)
            with mock.patch.object(
                    scraper_module.parser, "parse_posts",
                    lambda *a, **k: [{"id": i} for i in range(20)]):
                result = scraper.probe_posts_per_page(42, 500)
            self.assertIsNone(result["supported"])
            self.assertEqual(scraper.posts_per_page, 20)
            db.close()


class PrefetchTests(unittest.TestCase):
    def test_consumer_pause_does_not_idle_fetchers(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            started = []
            lock = threading.Lock()

            def get(path):
                with lock:
                    started.append(path)
                time.sleep(0.02)
                return path

            scraper = make_scraper(db, get, workers=2)
            scraper.prefetch_pages = 8
            with mock.patch.object(
                    scraper_module.parser, "parse_posts",
                    lambda html, tid, cid, page=1, per_page=20, include_bbcode=True:
                    [{"id": page}]):
                jobs = scraper._parallel_jobs(
                    range(1, 21), "posts",
                    lambda page: scraper._posts_payload(1, 7, page))
                first = next(jobs)
                self.assertIsNone(first[2])
                time.sleep(0.4)  # consumer stalls; producer must not
                with lock:
                    fetched = len(started)
                self.assertGreater(fetched, 4)
                rest = list(jobs)
            self.assertEqual(len(rest), 19)
            db.close()

    def test_buffer_gate_pauses_submission_then_resumes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            started = []

            def get(path):
                started.append(path)
                return path

            scraper = make_scraper(db, get, workers=2)
            db.buffer_max_bytes = 1000
            db.buffer_approx_bytes = lambda: 950  # >= 90% cap
            flush_requests = []
            db.request_flush_async = flush_requests.append
            with mock.patch.object(
                    scraper_module.parser, "parse_posts",
                    lambda html, tid, cid, page=1, per_page=20, include_bbcode=True:
                    [{"id": page}]):
                jobs = scraper._parallel_jobs(
                    range(1, 6), "posts",
                    lambda page: scraper._posts_payload(1, 7, page))
                result = []
                consumer = threading.Thread(
                    target=lambda: result.extend(jobs), daemon=True)
                consumer.start()
                time.sleep(0.3)
                self.assertEqual(started, [])  # gated: nothing fetched
                self.assertTrue(flush_requests)  # drain requested
                db.buffer_approx_bytes = lambda: 0  # drained
                consumer.join(timeout=5)
            self.assertEqual(len(result), 5)
            self.assertEqual(len(started), 5)
            db.close()

    def test_backfill_prefetches_next_list_page(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            events = []
            lock = threading.Lock()

            def record(event):
                with lock:
                    events.append(event)

            def get(path):
                if "/discuss/topic/" in path:
                    record("posts-start")
                    time.sleep(0.3)
                    record("posts-end")
                elif "page=2" in path:
                    record("list2")
                elif "/discuss/7/" in path:
                    record("list1")
                return path

            topic = {"id": 42, "category_id": 7, "title": "Big",
                     "author": "a", "replies": 0, "sticky": 0}

            def parse_topics(html, cid):
                return [dict(topic)] if "page=1" in html else []

            scraper = make_scraper(db, get, workers=2)
            patches = [
                mock.patch.object(
                    scraper_module.parser, "parse_categories",
                    lambda html: [{"id": 7, "name": "Help"}]),
                mock.patch.object(
                    scraper_module.parser, "parse_topic_list",
                    parse_topics),
                mock.patch.object(
                    scraper_module.parser, "parse_posts",
                    lambda html, tid, cid, page=1, per_page=20, include_bbcode=True:
                    [{"id": 1, "topic_id": tid, "category_id": cid,
                      "author": "a", "body_text": "x",
                      "created_at": "2026-01-01", "position": 1}]),
                mock.patch.object(
                    scraper_module.parser, "max_page",
                    lambda html: 2),
            ]
            for patcher in patches:
                patcher.start()
            try:
                scraper.run_backfill()
            finally:
                for patcher in patches:
                    patcher.stop()
            # Page 2 list fetch started while topic posts still ran.
            self.assertLess(events.index("list2"),
                            events.index("posts-end"))
            db.close()


if __name__ == "__main__":
    unittest.main()
