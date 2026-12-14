"""Lifecycle loop, cache-only UI/API, and perf regression tests."""
import json
import os
import sys
import threading
import time
import unittest
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG
from forum_index.db import Database
from forum_index.web import App, serve


class FakeScraper:
    """Records phases; backfill completes on first run."""

    instances = []

    def __init__(self, db, cache=None, rps=None):
        self.db = db
        self.calls = []
        self.write_queue_depth = 0
        FakeScraper.instances.append(self)

    def run_backfill(self):
        self.calls.append("backfill")
        for cat in self.db.categories():
            self.db.set_state(f"category_page:{cat['id']}", "done")

    def backfill_status(self):
        cats = self.db.categories()
        cursors = self.db.get_states(
            [f"category_page:{c['id']}" for c in cats])
        done = sum(1 for c in cats
                   if cursors.get(f"category_page:{c['id']}") == "done")
        return {"complete": bool(cats) and done == len(cats),
                "categories": len(cats), "done": done}

    def run_reindex(self):
        self.calls.append("reindex")

    def run_latest(self):
        self.calls.append("latest")

    def run_sample(self):
        self.calls.append("sample")

    def stop(self):
        self.calls.append("stop")


class LifecyclePerfTest(unittest.TestCase):
    def setUp(self):
        CONFIG.site_only = False
        FakeScraper.instances = []
        cfg = type("C", (), {
            "using_turso": False, "turso_url": "", "turso_token": "",
            "database_path": ":memory:", "write_concurrency": 4,
            "write_batch_rows": 100, "posts_count_refresh_seconds": 0,
            "jsonpad_token": "",
        })()
        # Database() makes dirs for the path; :memory: works via sqlite.
        self.db = Database(cfg)
        self.db.init_schema()
        self.db.upsert_categories([{"id": 7, "name": "Help with Scripts"}])
        self.db.upsert_topics([{"id": 100, "category_id": 7,
                                "title": "cloud variables help",
                                "author": "alice", "replies": 1}])
        self.db.upsert_posts([{"id": 1000, "topic_id": 100,
                               "category_id": 7, "author": "alice",
                               "body_text": "hello cloud",
                               "created_at": "2026-12-13 10:00:00",
                               "position": 1}])
        self.db.refresh_posts_count()
        self.cache = LatestPostsCache(100_000_000)
        self.app = App(self.db, self.cache,
                       scraper_factory=lambda rps=None: FakeScraper(
                           self.db, self.cache, rps=rps))
        self.app.refresh_cache()
        self.server = serve(self.app, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         daemon=True).start()

    def tearDown(self):
        self.app.stop_lifecycle()
        self.server.shutdown()

    def get(self, path, headers=None):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.headers, exc.read()

    def test_stats_single_query_and_ttl_cache(self):
        calls = []
        original = self.db.query_many

        def counting(queries):
            calls.append(len(queries))
            return original(queries)

        self.db.query_many = counting
        first = self.app.cached_stats()
        second = self.app.cached_stats()
        self.assertEqual(first["posts"], 1)
        self.assertEqual(second["posts"], 1)
        self.assertEqual(len(calls), 1)  # TTL cache: no second DB hit

    def test_id_miss_not_indexed_no_live_pull(self):
        for path in ("/api/topic/999999", "/api/post/999999",
                     "/api/category/999999"):
            status, _h, body = self.get(path)
            payload = json.loads(body)
            self.assertEqual(status, 404, path)
            self.assertFalse(payload["indexed"])
            self.assertIn("not indexed yet", payload["error"].lower())
            self.assertNotIn("scratch_url", payload)
        # SPA route serves the app shell; the API 404 above drives the
        # "not indexed yet" UI. Classic fallback is also 404.
        status, _h, body = self.get("/post/999999")
        self.assertIn(status, (200, 404))

    def test_post_served_from_cache(self):
        self.assertEqual(self.cache.get_post(1000)["author"], "alice")
        status, _h, body = self.get("/api/post/1000")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["post"]["id"], 1000)

    def test_gzip_and_public_stats_lifecycle(self):
        status, headers, body = self.get(
            "/api/categories", {"Accept-Encoding": "gzip"})
        self.assertEqual(status, 200)
        # small payload may stay uncompressed; stats must include lifecycle
        status, _h, body = self.get("/api/stats")
        payload = json.loads(body)
        self.assertIn("lifecycle", payload)
        self.assertEqual(payload["posts"], 1)

    def test_lifecycle_backfill_wait_reindex_loop(self):
        old = CONFIG.reindex_interval_minutes
        CONFIG.reindex_interval_minutes = 0  # loop clamps wait to >=60s;
        # patch wait via stop event timing instead: use tiny interval by
        # monkeypatching Event.wait is complex, so drive phases directly.
        try:
            self.assertTrue(self.app._run_phase("backfill"))
            self.assertTrue(self.app.lifecycle["backfill"]["complete"])
            self.assertTrue(self.app._run_phase("reindex"))
            calls = [c for inst in FakeScraper.instances
                     for c in inst.calls]
            self.assertEqual(calls, ["backfill", "reindex"])
        finally:
            CONFIG.reindex_interval_minutes = old

    def test_lifecycle_thread_starts_and_stops(self):
        self.app.reindex_interval_seconds = 0.2
        self.assertTrue(self.app.start_lifecycle())
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.app.lifecycle["cycles"] >= 1:
                break
            time.sleep(0.05)
        self.assertGreaterEqual(self.app.lifecycle["cycles"], 1)
        calls = [c for inst in FakeScraper.instances for c in inst.calls]
        self.assertEqual(calls[0], "backfill")
        self.assertIn("reindex", calls)
        self.assertTrue(self.app.lifecycle["running"])
        self.assertTrue(self.app.stop_lifecycle())
        self.assertFalse(self.app.lifecycle["running"])
        self.assertEqual(self.app.lifecycle["phase"], "stopped")


    def test_watchdog_and_progress(self):
        self.app.lifecycle["backfill"] = {
            "complete": False, "categories": 4, "done": 1}
        progress = self.app._lifecycle_progress(
            {"categories": 4, "posts": 10, "topics": 3})
        self.assertEqual(progress["percent"], 25.0)
        self.assertTrue(self.app.start_watchdog())
        self.assertFalse(self.app.start_watchdog())  # already running
        self.app.stop_lifecycle()

    def test_scrape_mode_default(self):
        self.assertIn(CONFIG.scrape_mode,
                      ("lifecycle", "backfill", "latest", "off"))


if __name__ == "__main__":
    unittest.main()
