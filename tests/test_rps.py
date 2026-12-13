import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database
from forum_index.scraper import Fetcher, RateLimiter
from forum_index.web import App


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
        config.db_flush_seconds = 0  # immediate writes in these tests
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        self.db = Database(config)
        self.db.init_schema()
        self.cache = LatestPostsCache(100, 100)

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
        # Persisted in DB.
        self.assertEqual(self.db.get_state("admin_rps"), "2.5")
        # Future scrapers/lifecycle phases are built with the new rate.
        self.assertEqual(factory(rps=app.rps).fetcher.limiter.rps, 2.5)
        # Survives restart: a fresh App on the same DB loads it.
        restarted = App(self.db, self.cache, scraper_factory=factory)
        self.assertEqual(restarted.rps, 2.5)
        self.assertEqual(restarted.admin_stats()["rps"], 2.5)

    def test_set_rps_clamps_to_polite_cap(self):
        app = App(self.db, self.cache)
        self.assertEqual(app.set_rps(100)["rps"], 10.0)
        self.assertEqual(app.set_rps(0)["rps"], 0.2)
        self.assertEqual(self.db.get_state("admin_rps"), "0.2")


if __name__ == "__main__":
    unittest.main()
