"""Frozen-binary multiprocessing guards + scraper UI parity/controls."""
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database
from forum_index.scraper import (Scraper, ScrapeStats,
                                 default_process_workers,
                                 multiprocessing_helper_action)
import scraper_ui


def sqlite_db(tmp):
    config = Config()
    config.jsonpad_token = ""
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 60
    db = Database(config)
    db.init_schema()
    return db


class FrozenHelperTests(unittest.TestCase):
    def test_resource_tracker_argv(self):
        self.assertEqual(
            multiprocessing_helper_action(
                ["-c", "from multiprocessing.resource_tracker "
                       "import main;main(3)"]),
            ("resource_tracker", 3))

    def test_fork_argv(self):
        self.assertEqual(
            multiprocessing_helper_action(
                ["--multiprocessing-fork", "tracker_fd=14",
                 "pipe_handle=9"]),
            ("fork", None))
        self.assertEqual(
            multiprocessing_helper_action(["tracker_fd=14"]),
            ("fork", None))

    def test_normal_mode_argv_untouched(self):
        self.assertIsNone(multiprocessing_helper_action(["backfill"]))
        self.assertIsNone(multiprocessing_helper_action([]))

    def test_frozen_windows_single_process_fallback(self):
        self.assertEqual(default_process_workers(
            1.0, 4, frozen=True, platform="nt"), 1)
        # Explicit override re-enables mp; Linux frozen keeps mp.
        self.assertEqual(default_process_workers(
            1.0, 4, override=4, frozen=True, platform="nt"), 4)
        self.assertEqual(default_process_workers(
            1.0, 4, frozen=True, platform="posix"), 4)
        self.assertEqual(default_process_workers(1.0, 4), 4)

    def test_dead_pool_falls_back_to_threads(self):
        import forum_index.scraper as mod
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            scraper = Scraper(db, rps=50, processes=2,
                              threads_per_process=2,
                              log=lambda *a: None)
            original_pool = mod._MpFetchPool
            original_parse = mod.parser.parse_posts

            class DeadPool:
                def __init__(self, *a, **kw):
                    self.processes = 2
                    self.capacity = 8
                    self._respawns = 0
                    self.deaths = 2

                def start(self):
                    pass

                def wait_healthy(self, timeout=1.0):
                    return False

                def close(self):
                    pass

                def alive_count(self):
                    return 0

            mod._MpFetchPool = DeadPool
            mod.parser.parse_posts = lambda *a, **kw: [{"id": 1}]
            scraper.fetcher.get = lambda path: "<html></html>"
            try:
                results = list(scraper._parallel_mp(
                    [1, 2], "posts",
                    lambda item: {"topic_id": item, "category_id": 7,
                                  "page": 1}))
                self.assertEqual(len(results), 2)
                self.assertTrue(all(r[2] is None for r in results))
                self.assertFalse(scraper.multiprocess)
                self.assertEqual(scraper.process_workers, 1)
            finally:
                mod._MpFetchPool = original_pool
                mod.parser.parse_posts = original_parse
                scraper.close()
                db.close()


class FakeScraper:
    def __init__(self, **kw):
        self.kw = kw
        self.stats = ScrapeStats()
        self.applied = []
        self.stopped = False
        from forum_index.scraper import Fetcher
        self.fetcher = Fetcher(kw.get("rps", 50), "test")

    def apply_config(self, cfg):
        self.applied.append(cfg)
        if cfg.get("rps") is not None:
            self.fetcher.limiter.set_rps(float(cfg["rps"]))
        return {"applied": {"rps": self.fetcher.limiter.rps},
                "pending_restart": {"processes": cfg.get("processes")}}

    def status(self):
        return {"rps": self.fetcher.limiter.rps,
                "rps_measured": 0, "proxies": self.fetcher.proxies.stats(),
                "run_stats": {"pages": 0, "topics": 0, "posts": 0,
                              "errors": 0}}

    def run_backfill(self):
        for _ in range(100):
            if self.stopped:
                break
            time.sleep(0.02)
        return self.stats

    def backfill_status(self):
        return {"complete": False, "categories": 0, "done": 0}

    def stop(self):
        self.stopped = True

    def close(self):
        pass


class UiControllerTests(unittest.TestCase):
    def make(self, tmp):
        db = sqlite_db(tmp)
        cache = LatestPostsCache(1_000_000, 100)
        ctl = scraper_ui.Controller(
            db=db, cache=cache,
            scraper_factory=lambda **kw: FakeScraper(**kw))
        return ctl, db

    def test_api_parity_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctl, db = self.make(tmp)
            try:
                db.upsert_categories([{"id": 7, "name": "Help",
                                       "group_name": "Making"}])
                db.set_state("category_page:7", "12")
                api = ctl.api()
                for key in ("running", "posts", "pps", "stats",
                            "categories", "checkpoints", "recent_runs",
                            "state", "db_buffer", "cache", "proxies",
                            "turso_rollover", "config", "errors", "logs"):
                    self.assertIn(key, api)
                self.assertEqual(api["categories"][0]["checkpoint"], "12")
                self.assertIn("flush_progress", api["db_buffer"])
                self.assertIn("cached_posts", api["cache"])
                self.assertNotIn("proxy_urls", api["config"])
            finally:
                db.close()

    def test_live_config_and_controls(self):
        with tempfile.TemporaryDirectory() as tmp:
            ctl, db = self.make(tmp)
            try:
                self.assertTrue(ctl.start("backfill")["ok"])
                deadline = time.monotonic() + 5
                while ctl.scraper is None and time.monotonic() < deadline:
                    time.sleep(0.02)
                result = ctl.apply_config({
                    "rps": 25, "workers": 16, "processes": 2,
                    "cpu_fraction": 0.5, "flush_seconds": 30,
                    "flush_slice_rows": 500, "buffer_max_mb": 50,
                    "public_proxies": False,
                    "proxy_urls": "http://user:pass@127.0.0.1:8080"})
                self.assertTrue(result["ok"], result)
                self.assertEqual(ctl.scraper.fetcher.limiter.rps, 25)
                self.assertEqual(db.flush_seconds, 30)
                self.assertEqual(db.flush_slice_rows, 500)
                self.assertEqual(db.buffer_max_bytes, 50_000_000)
                self.assertEqual(result["config"]["proxy_urls_count"], 1)
                self.assertNotIn("pass", str(result["config"]))
                self.assertTrue(ctl.control({"action": "flush"})["ok"])
                self.assertFalse(ctl.control(
                    {"action": "reset_cursors"})["ok"])  # needs confirm
                self.assertFalse(ctl.control(
                    {"action": "reset_cursors", "confirm": True})["ok"])
                ctl.stop()
                ctl.thread.join(timeout=5)
                self.assertFalse(ctl.running)
                self.assertTrue(ctl.control(
                    {"action": "reset_cursors", "confirm": True})["ok"])
            finally:
                ctl.stop()
                db.close()


if __name__ == "__main__":
    unittest.main()
