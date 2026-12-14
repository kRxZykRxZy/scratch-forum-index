import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG, Config
from forum_index.db import Database
from forum_index.scraper import Fetcher, RateLimiter
from forum_index.web import App, serve


class LiveRateChangeTests(unittest.TestCase):
    def test_speed_up_wakes_waiting_workers_immediately(self):
        limiter = RateLimiter(0.2)  # one request per 5s
        limiter.wait()  # consume the token
        done = threading.Event()
        worker = threading.Thread(
            target=lambda: (limiter.wait(), done.set()), daemon=True)
        worker.start()
        time.sleep(0.15)
        self.assertFalse(done.is_set())  # blocked at 0.2 req/s
        started = time.monotonic()
        limiter.set_rps(10)
        self.assertTrue(done.wait(1.0), "worker did not wake on set_rps")
        self.assertLess(time.monotonic() - started, 0.6)

    def test_slow_down_applies_to_next_requests(self):
        limiter = RateLimiter(10)
        limiter.wait()
        limiter.set_rps(2)  # 0.5s between requests
        started = time.monotonic()
        limiter.wait()
        limiter.wait()
        self.assertGreaterEqual(time.monotonic() - started, 0.8)

    def test_measured_rps_tracks_grants(self):
        limiter = RateLimiter(10)
        for _ in range(6):
            limiter.wait()
        self.assertEqual(limiter.total_grants, 6)
        measured = limiter.measured_rps(10.0)
        self.assertGreater(measured, 5)
        self.assertLessEqual(measured, 12)


class FakeScraper:
    def __init__(self, rps=None):
        self.fetcher = Fetcher(rps or 5, "test-agent")
        self.write_queue_depth = 0


class AdminRpsPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0  # immediate writes in these tests
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        self.db = Database(config)
        self.db.init_schema()
        self.cache = LatestPostsCache(100_000_000, 100)

    def tearDown(self):
        self.tmp.cleanup()

    def test_set_rps_applies_live_persists_and_feeds_future_scrapers(self):
        created = []

        def factory(rps=None):
            scraper = FakeScraper(rps)
            created.append(scraper)
            return scraper

        app = App(self.db, self.cache, scraper_factory=factory)
        running = factory(rps=app.rps)
        app.current_scraper = running

        status = app.set_rps(2.5)
        # Live: the running scraper's shared limiter changed at once.
        self.assertEqual(running.fetcher.limiter.rps, 2.5)
        self.assertEqual(status["rps"], 2.5)
        self.assertIn("rps_measured", status)
        # Persisted in DB (with version marker).
        self.assertEqual(self.db.get_state("admin_rps"), "2.5")
        self.assertEqual(self.db.get_state("admin_rps_version"), "3")
        self.assertTrue(status["persisted"])
        self.assertEqual(status["rps_source"], "admin")
        # Future scrapers/lifecycle phases are built with the new rate.
        self.assertEqual(factory(rps=app.rps).fetcher.limiter.rps, 2.5)
        # Survives restart: a fresh App on the same DB loads it.
        restarted = App(self.db, self.cache, scraper_factory=factory)
        self.assertEqual(restarted.rps, 2.5)
        self.assertEqual(restarted.admin_stats()["rps"], 2.5)

    def test_legacy_persisted_rps_is_ignored_for_new_default(self):
        # A pre-migration admin_rps (no version marker, saved under
        # the old 5 req/s default) must not override the new default.
        self.db.set_state("admin_rps", "5.0", immediate=True)
        app = App(self.db, self.cache)
        self.assertEqual(app.rps, CONFIG.scrape_rps)
        self.assertNotEqual(app.rps, 5.0)
        self.assertEqual(app.rps_source, "env_default")
        # Once the admin edits, the new value + version persist and
        # survive restart.
        app.set_rps(7)
        restarted = App(self.db, self.cache)
        self.assertEqual(restarted.rps, 7.0)
        self.assertEqual(restarted.rps_source, "admin")

    def test_set_rps_clamps_to_polite_cap(self):
        app = App(self.db, self.cache)
        self.assertEqual(app.set_rps(1000)["rps"], 100.0)
        self.assertEqual(app.set_rps(0)["rps"], 0.2)
        self.assertEqual(self.db.get_state("admin_rps"), "0.2")


class AdminHttpFlowTests(unittest.TestCase):
    """End-to-end: login -> POST /api/admin/config -> stats reflect it."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        self.db = Database(config)
        self.db.init_schema()
        self.cache = LatestPostsCache(100_000_000, 100)
        self._old_password = CONFIG.admin_password
        CONFIG.admin_password = "test-password"
        self.app = App(self.db, self.cache)
        self.server = serve(self.app, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        CONFIG.admin_password = self._old_password
        self.db.close()
        self.tmp.cleanup()

    def request(self, path, body=None, token=""):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(body).encode() if body is not None else None,
            headers=headers,
            method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_admin_can_change_rps_over_http(self):
        # Unauthenticated config change is rejected.
        status, _ = self.request("/api/admin/config", {"rps": 3})
        self.assertEqual(status, 401)
        # Login, then change req/s.
        status, data = self.request(
            "/api/admin/login", {"password": "test-password"})
        self.assertEqual(status, 200)
        token = data["token"]
        status, data = self.request(
            "/api/admin/config", {"rps": 10}, token)
        self.assertEqual(status, 200)
        self.assertEqual(data["rps"], 10.0)
        self.assertTrue(data["persisted"])
        # Admin stats and public stats both show the effective rate.
        status, data = self.request("/api/admin/stats", token=token)
        self.assertEqual(status, 200)
        self.assertEqual(data["rps"], 10.0)
        self.assertEqual(data["rps_source"], "admin")
        status, data = self.request("/api/stats")
        self.assertEqual(status, 200)
        self.assertEqual(data["rps"], 10.0)
        # A different edit applies too (not stuck at the first value).
        status, data = self.request(
            "/api/admin/config", {"rps": 4}, token)
        self.assertEqual(data["rps"], 4.0)
        status, data = self.request("/api/stats")
        self.assertEqual(data["rps"], 4.0)


if __name__ == "__main__":
    unittest.main()
