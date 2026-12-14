import os
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index import scraper as scraper_module
from forum_index.config import Config
from forum_index.db import Database, TursoClient
from forum_index.scraper import RateLimiter, Scraper, WritePipeline


def sqlite_db(tmp):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.db_flush_seconds = 0  # immediate writes in these tests
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    db = Database(config)
    db.init_schema()
    return db


class FakeTurso:
    """Records pipeline concurrency; each pipeline takes `delay`."""

    def __init__(self, delay=0.05):
        self.delay = delay
        self.lock = threading.Lock()
        self.current = 0
        self.max_concurrent = 0
        self.pipelines = 0
        self.statements = 0

    def pipeline(self, statements):
        with self.lock:
            self.current += 1
            self.pipelines += 1
            self.statements += len(statements)
            self.max_concurrent = max(self.max_concurrent, self.current)
        try:
            time.sleep(self.delay)
            return [[] for _ in statements]
        finally:
            with self.lock:
                self.current -= 1


class RateLimiterTests(unittest.TestCase):
    def test_total_rate_across_workers(self):
        limiter = RateLimiter(10)  # 10 req/s total, 8 workers
        started = time.monotonic()
        threads = [threading.Thread(
            target=lambda: [limiter.wait() for _ in range(2)])
            for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.monotonic() - started
        # 16 slots at 10/s: last slot starts at 1.5s, never faster.
        self.assertGreaterEqual(elapsed, 1.4)
        self.assertLess(elapsed, 3.0)

    def test_set_rps_and_pause(self):
        limiter = RateLimiter(5)
        limiter.set_rps(1000)  # clamped to hard max 100
        self.assertEqual(limiter.rps, 100)
        limiter.pause(0.3)
        started = time.monotonic()
        limiter.wait()
        self.assertGreaterEqual(time.monotonic() - started, 0.25)


class TursoWriteTests(unittest.TestCase):
    def turso_db(self, write_concurrency=4):
        config = Config()
        config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
        config.db_flush_seconds = 0  # immediate writes in these tests
        config.turso_url = "turso://example.aws-eu-central-1.turso.io"
        config.turso_token = "test-token"
        config.write_concurrency = write_concurrency
        db = Database(config)
        db.turso = FakeTurso()
        return db

    def test_turso_scheme_converted(self):
        client = TursoClient(
            "turso://scratchindexer-krxzykrxzy.aws-eu-central-1.turso.io",
            "token")
        self.assertEqual(
            client.base,
            "https://scratchindexer-krxzykrxzy.aws-eu-central-1.turso.io")
        self.assertEqual(TursoClient("libsql://x.turso.io", "t").base,
                         "https://x.turso.io")

    def test_batch_pipelines_run_concurrently(self):
        db = self.turso_db(write_concurrency=4)
        started = time.monotonic()
        db.batch([("INSERT INTO t VALUES (?)", [i]) for i in range(400)])
        elapsed = time.monotonic() - started
        self.assertEqual(db.turso.pipelines, 4)  # 400 stmts / 100 per pipeline
        self.assertGreater(db.turso.max_concurrent, 1)
        self.assertLessEqual(db.turso.max_concurrent, 4)
        self.assertLess(elapsed, 0.18)  # serial would be ~0.20s+

    def test_global_pipeline_cap_across_callers(self):
        db = self.turso_db(write_concurrency=2)
        threads = [threading.Thread(target=db.batch, args=(
            [("INSERT INTO t VALUES (?)", [i]) for i in range(400)],))
            for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertLessEqual(db.turso.max_concurrent, 2)

    def test_multi_row_upsert_dedupes_within_batch(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            posts = [{"id": i, "topic_id": 1, "author": "a",
                      "body_text": f"post {i}", "created_at": "2026-01-01",
                      "position": i} for i in range(1, 121)]
            posts.append({"id": 5, "topic_id": 1, "author": "a",
                          "body_text": "edited", "created_at": "2026-01-01",
                          "position": 5})
            self.assertEqual(db.upsert_posts(posts), 120)
            db.refresh_posts_count()
            self.assertEqual(db.stats()["posts"], 120)
            self.assertEqual(db.post(5)["body_text"], "edited")
            # Re-upsert is a no-op dedupe.
            db.upsert_posts(posts)
            self.assertEqual(db.stats()["posts"], 120)

    def test_bulk_state_and_topics_with_posts(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            db.set_states({"topic_page:1": "3", "topic_page:2": "done"})
            self.assertEqual(
                db.get_states(["topic_page:1", "topic_page:2", "missing"]),
                {"topic_page:1": "3", "topic_page:2": "done"})
            db.upsert_posts([{"id": 1, "topic_id": 7, "body_text": "x"}])
            self.assertEqual(db.topics_with_posts([7, 8]), {7})


class WritePipelineTests(unittest.TestCase):
    def test_bounded_queue_backpressure(self):
        pipeline = WritePipeline(writers=1, queue_size=2)
        pipeline.start()
        release = threading.Event()
        first = pipeline.submit(lambda: release.wait(5))
        pipeline.submit(lambda: None)
        pipeline.submit(lambda: None)  # queue now full (2 waiting)
        submitted = threading.Event()

        def submit_fourth():
            pipeline.submit(lambda: None)
            submitted.set()

        thread = threading.Thread(target=submit_fourth)
        thread.start()
        time.sleep(0.2)
        self.assertFalse(submitted.is_set())  # blocked = backpressure
        release.set()
        thread.join(timeout=5)
        self.assertTrue(submitted.is_set())
        first.result(timeout=5)
        pipeline.close()


def make_scraper(db, get, workers=4):
    scraper = Scraper(db, cache=None, rps=10, workers=workers,
                      write_concurrency=2, queue_size=4,
                      log=lambda *a: None, processes=1)
    scraper.fetcher.get = get
    scraper.fetcher.limiter.interval = 0.001  # test speed only
    return scraper


class ParallelScrapeTests(unittest.TestCase):
    def test_latest_fetches_in_parallel_and_dedupes(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            lock = threading.Lock()
            current = [0]
            max_concurrent = [0]

            def get(path):
                with lock:
                    current[0] += 1
                    max_concurrent[0] = max(max_concurrent[0], current[0])
                try:
                    time.sleep(0.05)
                    return path
                finally:
                    with lock:
                        current[0] -= 1

            def parse_topics(html, category_id):
                return [{"id": category_id * 100 + i,
                         "category_id": category_id, "title": f"T{i}",
                         "author": "a", "replies": 0, "sticky": 0}
                        for i in range(5)]

            def parse_posts(html, topic_id, category_id, page=1,
                            per_page=20, include_bbcode=True):
                return [{"id": topic_id * 10, "topic_id": topic_id,
                         "category_id": category_id, "author": "a",
                         "body_text": "hello", "created_at": "2026-01-01",
                         "position": 1}]

            categories = [{"id": c, "name": f"C{c}"} for c in range(1, 5)]
            scraper = make_scraper(db, get)
            with mock.patch.object(scraper_module.parser,
                                   "parse_topic_list", parse_topics), \
                    mock.patch.object(scraper_module.parser,
                                      "parse_posts", parse_posts):
                stats = scraper.run_latest(max_topics_per_category=5,
                                           categories=categories)
            self.assertGreater(max_concurrent[0], 1)
            self.assertEqual(stats.errors, 0)
            self.assertEqual(stats.topics, 20)
            self.assertEqual(stats.posts, 20)
            db.refresh_posts_count()
            self.assertEqual(db.stats()["posts"], 20)

    def test_backfill_cursor_contiguous_and_held_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = sqlite_db(tmp)
            fail_page_two = [True]

            def get(path):
                if "topic/42" in path and "page=2" in path \
                        and fail_page_two[0]:
                    raise RuntimeError("boom")
                if "topic/42" in path and "page=1" in path:
                    time.sleep(0.1)  # page 1 finishes last: out of order
                return path

            def parse_posts(html, topic_id, category_id, page=1,
                            per_page=20, include_bbcode=True):
                return [{"id": 4200 + page, "topic_id": topic_id,
                         "category_id": category_id, "author": "a",
                         "body_text": f"page {page}",
                         "created_at": "2026-01-01", "position": page}]

            topic = {"id": 42, "category_id": 7, "title": "Big",
                     "author": "a", "replies": 59, "sticky": 0}  # 3 pages
            scraper = make_scraper(db, get)
            patches = [
                mock.patch.object(
                    scraper_module.parser, "parse_categories",
                    lambda html: [{"id": 7, "name": "Help"}]),
                mock.patch.object(
                    scraper_module.parser, "parse_topic_list",
                    lambda html, cid: [dict(topic)]),
                mock.patch.object(
                    scraper_module.parser, "parse_posts", parse_posts),
                mock.patch.object(
                    scraper_module.parser, "max_page", lambda html: 1),
            ]
            for patcher in patches:
                patcher.start()
            try:
                stats = scraper.run_backfill()
                self.assertEqual(stats.errors, 1)
                # Page 3 stored but cursor stops at failed page 2, and
                # the category cursor is held for retry.
                self.assertEqual(db.get_state("topic_page:42"), "2")
                self.assertEqual(db.get_state("category_page:7", "1"), "1")
                db.refresh_posts_count()
                self.assertEqual(db.stats()["posts"], 2)  # pages 1 + 3

                fail_page_two[0] = False
                stats = scraper.run_backfill()
            finally:
                for patcher in patches:
                    patcher.stop()
            self.assertEqual(stats.errors, 0)
            self.assertEqual(db.get_state("topic_page:42"), "done")
            self.assertEqual(db.get_state("category_page:7"), "done")
            db.refresh_posts_count()
            self.assertEqual(db.stats()["posts"], 3)  # deduped re-scrape


if __name__ == "__main__":
    unittest.main()
