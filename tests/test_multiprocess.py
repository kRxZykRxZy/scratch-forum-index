"""Worker processes (100% backfill / 70% after) + async flush."""
import multiprocessing
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG, Config
from forum_index.db import Database
from forum_index.scraper import (RateLimiter, Scraper, _LimiterState,
                                 _MpFetchPool, _run_job,
                                 cpu_worker_count)


def _limiter_worker(state, queue, waits):
    limiter = RateLimiter(20, state=state)
    for _ in range(waits):
        limiter.wait()
        queue.put(time.monotonic())


def sqlite_db(tmp, flush_seconds=0):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = flush_seconds
    db = Database(config)
    db.init_schema()
    return db


class CpuWorkerCountTests(unittest.TestCase):
    def test_seventy_percent_of_cores(self):
        self.assertEqual(cpu_worker_count(0.7, cores=4), 3)
        self.assertEqual(cpu_worker_count(0.7, cores=8), 6)
        self.assertEqual(cpu_worker_count(0.7, cores=16), 11)
        self.assertEqual(cpu_worker_count(0.7, cores=2), 1)

    def test_small_cpu_and_zero_fraction_fall_back(self):
        self.assertEqual(cpu_worker_count(0.7, cores=1), 1)
        self.assertEqual(cpu_worker_count(0.7, cores=0.1), 1)  # Render
        self.assertEqual(cpu_worker_count(0, cores=16), 1)

    def test_override_wins(self):
        self.assertEqual(cpu_worker_count(0.7, cores=16, override=1), 1)
        self.assertEqual(cpu_worker_count(0, cores=16, override=5), 5)


class SharedLimiterTests(unittest.TestCase):
    def test_aggregate_rate_across_processes(self):
        ctx = multiprocessing.get_context("spawn")
        state = _LimiterState(20, ctx=ctx)
        queue = ctx.Queue()
        procs = [ctx.Process(target=_limiter_worker,
                             args=(state, queue, 4))
                 for _ in range(3)]
        started = time.monotonic()
        for proc in procs:
            proc.start()
        times = sorted(queue.get(timeout=10) for _ in range(12))
        for proc in procs:
            proc.join(timeout=10)
        # 12 grants at 20/s aggregate: last no earlier than 11/20s.
        self.assertGreaterEqual(times[-1] - started, 0.5)
        self.assertEqual(RateLimiter(20, state=state).total_grants, 12)
        # Admin set_rps reaches the shared bucket.
        RateLimiter(20, state=state).set_rps(50)
        self.assertEqual(RateLimiter(20, state=state).rps, 50)


class PoolTests(unittest.TestCase):
    def test_pool_ipc_and_error_result(self):
        ctx = multiprocessing.get_context("spawn")
        pool = _MpFetchPool(2, 2, _LimiterState(50, ctx=ctx),
                            "test-agent", log=lambda *a: None)
        pool.start()
        try:
            pool.submit(1, "nope", {})
            message = None
            deadline = time.monotonic() + 15
            while message is None and time.monotonic() < deadline:
                message = pool.get_result(timeout=1)
            self.assertIsNotNone(message)
            job_id, ok, _result, _pages, error = message
            self.assertEqual(job_id, 1)
            self.assertFalse(ok)
            self.assertIn("unknown scrape job", error["message"])
        finally:
            pool.close()

    def test_run_job_posts_with_fake_fetcher(self):
        class FakeFetcher:
            def get(self, path):
                return path
        import forum_index.scraper as scraper_module
        original = scraper_module.parser.parse_posts
        scraper_module.parser.parse_posts = (
            lambda html, tid, cid, page=1, per_page=20, include_bbcode=True:
            [{"id": 1, "topic_id": tid}])
        try:
            result, pages = _run_job(
                FakeFetcher(), "posts",
                {"topic_id": 42, "category_id": 7, "page": 2})
        finally:
            scraper_module.parser.parse_posts = original
        self.assertEqual(pages, 1)
        self.assertEqual(result[0]["topic_id"], 42)

    def test_scraper_cpu_status_and_close(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            scraper = Scraper(db, rps=50, processes=3,
                              threads_per_process=8,
                              log=lambda *a: None)
            try:
                status = scraper.cpu_status()
                self.assertTrue(status["scrape_multiprocess"])
                self.assertEqual(status["scrape_processes"], 3)
                self.assertEqual(status["scrape_fetch_threads"], 24)
                # Queue/write floors scale with the pool.
                self.assertGreaterEqual(scraper.queue_size, 30)
            finally:
                scraper.close()
                db.close()


class AsyncFlushTests(unittest.TestCase):
    def test_backlog_stays_buffered_until_manual_flush(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp, flush_seconds=60)
            try:
                db.flush_slice_rows = 5
                db.upsert_posts([
                    {"id": i, "topic_id": 1, "author": "a",
                     "body_text": f"p{i}",
                     "created_at": "2026-01-01", "position": i}
                    for i in range(1, 13)])
                # No row cap / slice trigger: backlog alone (timer
                # is 60s away) must not flush.
                time.sleep(0.3)
                self.assertEqual(db.buffer_stats()["buffered_total"], 12)
                # Manual async flush drains it in slices.
                db.request_flush_async("admin")
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    if db.buffer_stats()["buffered_total"] == 0:
                        break
                    time.sleep(0.02)
                stats = db.buffer_stats()
                self.assertEqual(stats["buffered_total"], 0)
                self.assertEqual(stats["flushed_rows_total"], 12)
                self.assertEqual(stats["flush_progress"]["percent"], 100.0)
                self.assertFalse(stats["flush_progress"]["active"])
            finally:
                db.close()

    def test_writer_never_waits_on_slow_flush(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp, flush_seconds=60)
            try:
                db.flush_slice_rows = 2
                original = db._write_posts

                def slow(posts, progress=None):
                    time.sleep(0.6)
                    return original(posts, progress=progress)
                db._write_posts = slow
                started = time.monotonic()
                db.upsert_posts([
                    {"id": i, "topic_id": 1, "author": "a",
                     "body_text": "x", "created_at": "2026-01-01",
                     "position": i} for i in range(1, 5)])
                # Returns at once; flush runs async on the worker.
                self.assertLess(time.monotonic() - started, 0.3)
                db.request_flush_async("admin")
                deadline = time.monotonic() + 5
                saw_progress = False
                while time.monotonic() < deadline:
                    stats = db.buffer_stats()
                    if stats["flush_progress"]["active"]:
                        saw_progress = True
                    if stats["buffered_total"] == 0 \
                            and not stats["flushing"]:
                        break
                    time.sleep(0.02)
                self.assertTrue(saw_progress)
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
            finally:
                db._write_posts = original
                db.close()

    def test_pipeline_timeout_from_config(self):
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.turso_url = "turso://example.turso.io"
        config.turso_token = "test-token"
        config.write_pipeline_timeout_seconds = 7
        config.db_flush_seconds = 0
        db = Database(config)
        self.assertEqual(db.turso.timeout, 7)
        self.assertEqual(db.buffer_stats()
                         ["write_pipeline_timeout_seconds"], 7)

    def test_flush_defaults_60s_100mb_no_row_cap(self):
        # Local .env / Render dashboard can override; defaults and
        # shipped templates must agree: flush 60s, CounterAPI sync
        # 120s (2 minutes), 100MB buffer cap.
        self.assertFalse(hasattr(CONFIG, "db_buffer_max_rows"))
        root = os.path.join(os.path.dirname(__file__), "..")
        with open(os.path.join(root, "forum_index", "config.py")) as fh:
            source = fh.read()
        self.assertIn('_float("DB_FLUSH_SECONDS", 60.0)', source)
        self.assertIn('_float("COUNTERAPI_SYNC_SECONDS", 120.0)', source)
        self.assertIn('_int("DB_BUFFER_MAX_BYTES", 100_000_000)', source)
        self.assertNotIn("DB_BUFFER_MAX_ROWS", source)
        with open(os.path.join(root, ".env.example")) as fh:
            example = fh.read()
        self.assertIn("DB_FLUSH_SECONDS=60", example)
        self.assertIn("COUNTERAPI_SYNC_SECONDS=120", example)
        self.assertIn("DB_BUFFER_MAX_BYTES=100000000", example)
        self.assertNotIn("DB_BUFFER_MAX_ROWS", example)
        with open(os.path.join(root, "render.yaml")) as fh:
            text = fh.read()
        self.assertIn('key: DB_FLUSH_SECONDS\n        value: "60"', text)
        self.assertIn('key: COUNTERAPI_SYNC_SECONDS\n'
                      '        value: "120"', text)
        self.assertIn('key: DB_BUFFER_MAX_BYTES\n'
                      '        value: "100000000"', text)
        self.assertNotIn("DB_BUFFER_MAX_ROWS", text)
        self.assertIn('key: SCRAPE_CPU_FRACTION\n        value: "0"', text)


class CacheSkipTests(unittest.TestCase):
    def test_old_backfill_posts_skip_full_cache(self):
        cache = LatestPostsCache(max_bytes=9_000, body_chars=100)
        newest = [{"id": i, "created_at": f"2026-01-{i:02d}",
                   "body_text": "x" * 50} for i in range(1, 30)]
        cache.refresh(list(reversed(newest)))
        before = cache.stats()["cached_posts"]
        cache.add([{"id": 9999, "created_at": "2012-01-01",
                    "body_text": "old"}])
        self.assertEqual(cache.stats()["cached_posts"], before)
        self.assertIsNone(cache.get_post(9999))


if __name__ == "__main__":
    unittest.main()
