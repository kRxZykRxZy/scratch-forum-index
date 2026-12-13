"""Write-buffer tests: scraped rows flush to the DB in batches every
DB_FLUSH_SECONDS (default 60), not page by page. Cache/UI reads see
buffered rows immediately; checkpoints never persist ahead of rows."""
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
from forum_index.scraper import Scraper
from forum_index.web import App, serve


def buffered_db(tmp, flush_seconds=60, max_rows=20_000,
                max_bytes=67_108_864):
    config = Config()
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = flush_seconds
    config.db_buffer_max_rows = max_rows
    config.db_buffer_max_bytes = max_bytes
    db = Database(config)
    db.init_schema()
    return db


def post(pid, topic_id=100, **extra):
    return {"id": pid, "topic_id": topic_id, "category_id": 7,
            "author": "alice", "body_text": f"post {pid}",
            "body_bbcode": f"[b]post {pid}[/b]",
            "created_at": "2026-12-13 10:00:00", "position": pid,
            **extra}


def raw_count(db, table):
    return db.query(f"SELECT COUNT(*) AS n FROM {table}")[0]["n"]


class BufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = buffered_db(self.tmp.name)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_rows_buffer_then_flush_in_one_batch(self):
        self.db.upsert_categories([{"id": 7, "name": "Help with Scripts"}])
        self.db.upsert_topics([{"id": 100, "category_id": 7,
                                "title": "cloud help", "author": "alice"}])
        self.db.upsert_posts([post(1), post(2)])
        # Nothing in the DB yet...
        self.assertEqual(raw_count(self.db, "posts"), 0)
        self.assertEqual(raw_count(self.db, "topics"), 0)
        self.assertEqual(raw_count(self.db, "categories"), 0)
        stats = self.db.buffer_stats()
        self.assertTrue(stats["enabled"])
        self.assertEqual(stats["flush_seconds"], 60)
        self.assertEqual(stats["buffered_posts"], 2)
        self.assertEqual(stats["buffered_topics"], 1)
        self.assertEqual(stats["buffered_categories"], 1)
        self.assertEqual(stats["buffered_total"], 4)
        self.assertGreater(stats["buffer_approx_bytes"], 0)
        self.assertTrue(stats["next_flush_at"])
        self.assertGreater(stats["seconds_until_flush"], 50)
        # ...but reads/UI see buffered rows immediately.
        self.assertEqual(self.db.post(1)["topic_title"], "cloud help")
        self.assertEqual(self.db.post(1)["category_name"],
                         "Help with Scripts")
        self.assertEqual([p["id"] for p in self.db.latest_posts(10)],
                         [2, 1])
        self.assertEqual([p["id"] for p in
                          self.db.posts_in_topic(100)], [1, 2])
        self.assertEqual(self.db.count_posts_in_topic(100), 2)
        self.assertEqual(self.db.topic(100)["title"], "cloud help")
        self.assertEqual(self.db.categories()[0]["name"],
                         "Help with Scripts")
        self.assertEqual(self.db.topics_with_posts([100, 101]), {100})
        self.assertEqual([p["id"] for p in
                          self.db.search_posts(q="post 2")], [2])

        result = self.db.flush_buffer(reason="test")
        self.assertEqual(result["buffered_total"], 0)
        self.assertEqual(result["last_flush_rows"], 4)
        self.assertEqual(result["last_flush_reason"], "test")
        self.assertTrue(result["last_flush_at"])
        self.assertEqual(raw_count(self.db, "posts"), 2)
        self.assertEqual(self.db.stats()["posts"], 2)

    def test_dedupe_in_buffer_last_wins_preserves_nonempty(self):
        self.db.upsert_posts([post(1), post(1, body_text="edited",
                                            body_bbcode="")])
        self.assertEqual(self.db.buffer_stats()["buffered_posts"], 1)
        self.db.flush_buffer()
        row = self.db.post(1)
        self.assertEqual(row["body_text"], "edited")
        self.assertEqual(row["body_bbcode"], "[b]post 1[/b]")  # preserved
        self.assertEqual(raw_count(self.db, "posts"), 1)

    def test_cache_updates_immediately_before_flush(self):
        cache = LatestPostsCache(100_000_000)
        scraper = Scraper(self.db, cache, rps=5)
        topic = {"id": 100, "category_id": 7, "title": "cloud help"}
        scraper._store_posts([post(5)], topic)
        self.assertEqual([p["id"] for p in cache.latest(10)], [5])
        self.assertEqual(raw_count(self.db, "posts"), 0)  # not flushed
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)

    def test_checkpoints_buffer_with_rows_and_overlay_reads(self):
        self.db.upsert_posts([post(1)])
        self.db.set_state("topic_page:100", "done")
        self.db.set_states({"category_page:7": "3"})
        # Reads overlay the buffer; raw DB has neither rows nor state.
        self.assertEqual(self.db.get_state("topic_page:100"), "done")
        self.assertEqual(
            self.db.get_states(["category_page:7", "missing"]),
            {"category_page:7": "3"})
        # (scrape_state also holds the FTS backfill marker written by
        # init_schema, so count only the checkpoint keys here.)
        checkpoints = lambda: self.db.query(
            "SELECT COUNT(*) AS n FROM scrape_state "
            "WHERE key IN ('topic_page:100', 'category_page:7')"
        )[0]["n"]
        self.assertEqual(checkpoints(), 0)
        self.assertEqual(raw_count(self.db, "posts"), 0)
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(checkpoints(), 2)

    def test_record_run_flushes_first(self):
        self.db.upsert_posts([post(1)])
        self.db.record_run("latest", "2026-12-13 10:00:00", 1, 1, 1, 0)
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(raw_count(self.db, "scrape_runs"), 1)
        self.assertEqual(self.db.buffer_stats()["buffered_total"], 0)

    def test_flush_failure_retains_buffer_then_recovers(self):
        self.db.upsert_posts([post(1)])
        original = self.db._write_posts

        def boom(posts):
            raise RuntimeError("turso down")

        self.db._write_posts = boom
        with self.assertRaises(RuntimeError):
            self.db.flush_buffer()
        stats = self.db.buffer_stats()
        self.assertEqual(stats["buffered_posts"], 1)  # retained
        self.assertIn("turso down", stats["last_flush_error"])
        self.db._write_posts = original
        self.db.flush_buffer()
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(self.db.buffer_stats()["last_flush_error"], "")

    def test_close_flushes(self):
        self.db.upsert_posts([post(9)])
        self.db.close()
        # Reopen write-through to inspect what close() persisted.
        config = Config()
        config.turso_url = ""
        config.turso_token = ""
        config.database_path = os.path.join(self.tmp.name, "test.db")
        config.db_flush_seconds = 0
        reopened = Database(config)
        self.assertEqual(raw_count(reopened, "posts"), 1)
        reopened.close()
        self.db = reopened  # tearDown closes again (idempotent)


class TimerAndCapTests(unittest.TestCase):
    def test_timer_flushes_every_interval(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=0.2)
            try:
                db.upsert_posts([post(1)])
                self.assertEqual(raw_count(db, "posts"), 0)
                deadline = time.monotonic() + 3
                while raw_count(db, "posts") == 0 \
                        and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertEqual(raw_count(db, "posts"), 1)
                self.assertEqual(db.buffer_stats()["last_flush_reason"],
                                 "timer")
            finally:
                db.close()

    def test_row_cap_flushes_early(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=60, max_rows=3)
            try:
                db.upsert_posts([post(1), post(2)])
                self.assertEqual(raw_count(db, "posts"), 0)
                db.upsert_posts([post(3)])  # hits cap -> early flush
                self.assertEqual(raw_count(db, "posts"), 3)
                self.assertEqual(db.buffer_stats()["last_flush_reason"],
                                 "cap")
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
            finally:
                db.close()

    def test_byte_cap_flushes_early(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=60, max_bytes=2000)
            try:
                db.upsert_posts([post(1, body_text="x" * 5000)])
                self.assertEqual(raw_count(db, "posts"), 1)
                self.assertEqual(db.buffer_stats()["buffered_total"], 0)
            finally:
                db.close()

    def test_write_through_when_flush_seconds_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = buffered_db(tmp, flush_seconds=0)
            try:
                self.assertFalse(db.buffer_stats()["enabled"])
                db.upsert_posts([post(1)])
                self.assertEqual(raw_count(db, "posts"), 1)
            finally:
                db.close()


class AdminBufferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = buffered_db(self.tmp.name)
        self.cache = LatestPostsCache(100_000_000)
        self._old_password = CONFIG.admin_password
        CONFIG.admin_password = "test-admin-password"
        self.app = App(self.db, self.cache)
        self.server = serve(self.app, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever,
                         daemon=True).start()
        self.token = self.app.make_admin_token()

    def tearDown(self):
        self.server.shutdown()
        CONFIG.admin_password = self._old_password
        self.db.close()
        self.tmp.cleanup()

    def request(self, path, body=None, admin=False):
        headers = {"Content-Type": "application/json"}
        if admin:
            headers["Authorization"] = f"Bearer {self.token}"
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

    def test_admin_stats_and_flush_button_endpoint(self):
        self.db.upsert_posts([post(1), post(2)])
        status, stats = self.request("/api/admin/stats", admin=True)
        self.assertEqual(status, 200)
        self.assertEqual(stats["db_buffer"]["buffered_posts"], 2)
        self.assertTrue(stats["db_buffer"]["next_flush_at"])
        # Unauthorised flush is refused and writes nothing.
        status, _ = self.request("/api/admin/flush", body={})
        self.assertEqual(status, 401)
        self.assertEqual(raw_count(self.db, "posts"), 0)
        # Admin Flush now persists immediately.
        status, payload = self.request("/api/admin/flush", body={},
                                       admin=True)
        self.assertEqual(status, 200)
        self.assertTrue(payload["flushed"])
        self.assertEqual(payload["db_buffer"]["buffered_total"], 0)
        self.assertEqual(payload["db_buffer"]["last_flush_reason"],
                         "admin")
        self.assertEqual(raw_count(self.db, "posts"), 2)

    def test_pause_flushes_buffer(self):
        self.db.upsert_posts([post(3)])
        self.assertFalse(self.app.pause_scrape())  # nothing running
        self.assertEqual(raw_count(self.db, "posts"), 1)
        self.assertEqual(self.db.buffer_stats()["last_flush_reason"],
                         "pause")




class TursoPipelineShapeTests(unittest.TestCase):
    def test_close_result_entry_is_truncated(self):
        # Live bug: Turso sometimes returns a result for the trailing
        # "close" request, making query_many unpack 3 values for 2
        # queries (/api/stats 500). Results must match statements.
        import io
        from unittest import mock
        from forum_index.db import TursoClient
        payload = {"results": [
            {"type": "ok", "response": {"type": "execute", "result": {
                "cols": [{"name": "n"}],
                "rows": [[{"type": "integer", "value": "7"}]]}}},
            {"type": "ok", "response": {"type": "execute", "result": {
                "cols": [], "rows": []}}},
            {"type": "ok", "response": {"type": "close"}},
        ]}
        client = TursoClient("turso://example.turso.io", "token")
        fake_resp = mock.MagicMock()
        fake_resp.read.return_value = json.dumps(payload).encode()
        fake_resp.__enter__ = lambda s: fake_resp
        fake_resp.__exit__ = lambda s, *a: False
        with mock.patch("urllib.request.urlopen", return_value=fake_resp):
            results = client.pipeline(
                [("SELECT 7 AS n", []), ("SELECT 1", [])])
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0], [{"n": 7}])


if __name__ == "__main__":
    unittest.main()
