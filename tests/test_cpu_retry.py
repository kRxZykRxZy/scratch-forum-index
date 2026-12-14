"""100%-CPU backfill (70% after) + write-timeout retry/resume tests."""
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG, Config
from forum_index.db import Database
from forum_index.scraper import Scraper, cpu_worker_count
from forum_index.web import App


def sqlite_db(tmp):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 60
    db = Database(config)
    db.init_schema()
    db.upsert_categories([{"id": 7, "name": "Help with Scripts"}])
    db.flush_buffer()
    return db


def wait_until(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


class CpuBudgetTests(unittest.TestCase):
    def test_backfill_all_cores_after_seventy_percent(self):
        self.assertEqual(cpu_worker_count(1.0, cores=4), 4)
        self.assertEqual(cpu_worker_count(1.0, cores=8), 8)
        self.assertEqual(cpu_worker_count(0.7, cores=4), 3)
        self.assertEqual(CONFIG.scrape_cpu_fraction, 1.0)
        self.assertEqual(CONFIG.scrape_cpu_fraction_after_backfill, 0.7)
        root = os.path.join(os.path.dirname(__file__), "..")
        for name in (".env", ".env.example"):
            with open(os.path.join(root, name)) as fh:
                text = fh.read()
            self.assertIn("SCRAPE_CPU_FRACTION=1.0", text, name)
            self.assertIn("SCRAPE_CPU_FRACTION_AFTER_BACKFILL=0.7",
                          text, name)

    def test_pool_sized_to_saturate_at_50_rps(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            scraper = Scraper(db, rps=50, cpu_fraction=1.0,
                              cpu_mode="backfill", processes=4,
                              log=lambda *a: None)
            try:
                status = scraper.cpu_status()
                self.assertEqual(status["cpu_fraction"], 1.0)
                self.assertEqual(status["cpu_mode"], "backfill")
                self.assertEqual(status["scrape_processes"], 4)
                # ~4 in-flight per req/s: 200 total, 50/process.
                self.assertEqual(status["scrape_threads_per_process"], 50)
                self.assertEqual(status["scrape_fetch_threads"], 200)
                self.assertGreaterEqual(scraper.queue_size, 208)
            finally:
                scraper.close()
                db.close()


class FlakyScraper:
    """Fails with a Turso write timeout, then succeeds."""

    instances = []
    failures = {"backfill": 1, "reindex": 1, "latest": 2}

    def __init__(self, db, cache=None, rps=None, cpu_fraction=None,
                 cpu_mode=None):
        self.db = db
        self.cpu_fraction = cpu_fraction
        self.cpu_mode = cpu_mode
        self.write_queue_depth = 0
        FlakyScraper.instances.append(self)

    def _maybe_fail(self, mode):
        if FlakyScraper.failures.get(mode, 0) > 0:
            FlakyScraper.failures[mode] -= 1
            raise RuntimeError(
                "2 of 69 write statements failed: <urlopen error "
                "The write operation timed out>")

    def run_backfill(self):
        self._maybe_fail("backfill")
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
        self._maybe_fail("reindex")

    def run_latest(self):
        self._maybe_fail("latest")

    def run_sample(self):
        pass

    def stop(self):
        pass

    def close(self):
        pass

    def cpu_status(self):
        return {"cpu_fraction": self.cpu_fraction,
                "cpu_mode": self.cpu_mode}


class RetryResumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = sqlite_db(self.tmp.name)
        self.cache = LatestPostsCache(100_000_000)
        FlakyScraper.instances = []
        FlakyScraper.failures = {"backfill": 1, "reindex": 1,
                                 "latest": 2}
        self.app = App(
            self.db, self.cache,
            scraper_factory=lambda **kw: FlakyScraper(
                self.db, self.cache, **kw))
        self.app.background_retry_delays = (0.05,)
        self.app.lifecycle_retry_delays = (0.05,)
        self.app.reindex_interval_seconds = 0.05

    def tearDown(self):
        self.app.stop_lifecycle()
        self.db.close()
        self.tmp.cleanup()

    def test_background_scrape_retries_write_timeout(self):
        self.assertTrue(self.app.trigger_scrape("latest"))
        self.assertTrue(wait_until(
            lambda: len(FlakyScraper.instances) >= 3
            and not self.app.scraping))
        # Latest runs after backfill: 70% CPU.
        self.assertEqual(
            [i.cpu_fraction for i in FlakyScraper.instances],
            [0.7, 0.7, 0.7])
        self.assertEqual(self.app.lifecycle["last_error"], "")

    def test_lifecycle_resumes_and_drops_cpu_after_backfill(self):
        self.assertTrue(self.app.start_lifecycle())
        self.assertTrue(wait_until(
            lambda: self.app.lifecycle["cycles"] >= 1))
        fractions = [(i.cpu_mode, i.cpu_fraction)
                     for i in FlakyScraper.instances]
        # Backfill timeout -> resume at 100%; reindex timeout ->
        # resume at 70%. Lifecycle never died.
        self.assertEqual(fractions[:2],
                         [("backfill", 1.0), ("backfill", 1.0)])
        self.assertIn(("reindex", 0.7), fractions)
        self.assertTrue(self.app.lifecycle["running"])
        self.assertEqual(self.app.lifecycle["last_error"], "")

    def test_record_run_never_aborts_on_flush_timeout(self):
        self.db.upsert_posts([{
            "id": 1, "topic_id": 100, "category_id": 7,
            "author": "alice", "body_text": "hi",
            "created_at": "2026-12-13 10:00:00", "position": 1}])
        original = self.db._write_posts

        def boom(posts, progress=None):
            raise RuntimeError("The write operation timed out")

        self.db._write_posts = boom
        try:
            # No forced flush: history row lands, post stays buffered
            # for the async flush worker to retry.
            self.db.record_run("latest", "2026-12-13 10:00:00",
                               1, 1, 1, 0)
        finally:
            self.db._write_posts = original
        self.assertEqual(self.db.buffer_stats()["buffered_posts"], 1)
        self.db.flush_buffer()
        self.assertEqual(self.db.buffer_stats()["buffered_posts"], 0)


if __name__ == "__main__":
    unittest.main()
