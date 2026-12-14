"""Plain-text /api/posts-per-second: rolling 60s count delta."""
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database
from forum_index.web import App, serve


def make_db(tmp):
    config = Config()
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 3600  # manual flushes only
    config.posts_count_refresh_seconds = 0  # no background counts
    config.posts_count_baseline = 0
    db = Database(config)
    db.init_schema()
    return db


class PostsPerSecondTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = make_db(self.tmp.name)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_none_until_two_samples(self):
        self.db._posts_count_samples = []
        self.assertIsNone(self.db.posts_per_second(now=100.0))
        self.db._posts_count_samples = [(100.0, 500)]
        self.assertIsNone(self.db.posts_per_second(now=100.0))

    def test_delta_over_60s_window(self):
        self.db._posts_count_samples = [(0.0, 1000), (60.0, 1600)]
        self.assertEqual(self.db.posts_per_second(now=60.0), 10.0)

    def test_window_start_interpolated(self):
        # 20/s throughout; window start (t=60) count interpolates
        # to 1200, so rate over last 60s is still 20.
        self.db._posts_count_samples = [(0.0, 0), (120.0, 2400)]
        self.assertEqual(self.db.posts_per_second(now=120.0), 20.0)

    def test_short_span_uses_actual_span(self):
        # Only 15s of history (one refresh interval): 150/15 = 10.
        self.db._posts_count_samples = [(45.0, 1000), (60.0, 1150)]
        self.assertEqual(self.db.posts_per_second(now=60.0), 10.0)

    def test_decreasing_total_resets_history(self):
        self.db._posts_count_samples = [(0.0, 5000), (60.0, 5600)]
        with self.db._posts_count_lock:
            self.db._record_posts_count_sample(75.0, 10)
        self.assertEqual(self.db._posts_count_samples, [(75.0, 10)])
        self.assertIsNone(self.db.posts_per_second(now=75.0))

    def test_stale_latest_sample_is_zero(self):
        self.db.posts_count_refresh_seconds = 15.0
        self.db._posts_count_samples = [(0.0, 0), (60.0, 600)]
        self.assertEqual(self.db.posts_per_second(now=1000.0), 0.0)

    def test_plain_text_endpoint(self):
        now = time.monotonic()
        self.db._posts_count_samples = [(now - 60, 1000), (now, 1750)]
        app = App(self.db, LatestPostsCache(100_000_000))
        server = serve(app, "127.0.0.1", 0)
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        try:
            port = server.server_address[1]
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/api/posts-per-second",
                    timeout=10) as resp:
                self.assertIn("text/plain",
                              resp.headers["Content-Type"])
                body = resp.read().decode()
            self.assertEqual(body, "12.5")  # just the number, no JSON
            self.assertEqual(float(body), 12.5)
            for route in ("/api/posts-count", "/api/posts"):
                with urllib.request.urlopen(
                        f"http://127.0.0.1:{port}{route}",
                        timeout=10) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertIn("text/plain",
                                  resp.headers["Content-Type"])
                    self.assertTrue(resp.read().decode().isdigit())
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()


class LiveBufferedRateTests(unittest.TestCase):
    """10-min flush: count/pps include buffered unflushed posts."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = make_db(self.tmp.name)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def _post(self, pid):
        return {"id": pid, "topic_id": 1, "category_id": 1,
                "author": "a", "body_text": "x", "body_bbcode": "x",
                "created_at": "2026-01-01 00:00:00", "position": 1}

    def test_live_total_includes_buffered_new_not_duplicates(self):
        # One post already in DB, then buffer it again + 2 new.
        self.db._write_posts([self._post(1)])
        self.db._buffer_add("posts", [self._post(1), self._post(2),
                                      self._post(3)])
        status = self.db.refresh_posts_count()
        self.assertEqual(status["db_total"], 1)
        self.assertEqual(status["buffered_new_posts"], 2)
        self.assertEqual(status["total"], 3)
        # More buffering moves the live total without a flush.
        self.db._buffer_add("posts", [self._post(4)])
        self.assertEqual(
            self.db.posts_count_status()["total"], 4)

    def test_pps_nonzero_while_buffering(self):
        now = time.monotonic()
        self.db._posts_count_total = 1000
        self.db._posts_count_samples = [(now - 60, 1000)]
        self.db._buffer_add(
            "posts", [self._post(10000 + i) for i in range(600)])
        rate = self.db.posts_per_second(now=now)
        self.assertIsNotNone(rate)
        self.assertGreater(rate, 9.0)  # ~600 buffered / 60s
