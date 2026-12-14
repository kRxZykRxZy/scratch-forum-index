"""Frozen posts-count regressions (44,443 live, 2026-12-13).

Root cause: checkpoint states only flushed when the write buffer
fully emptied. With flush slower than scrape the backlog never
emptied, cursors never persisted, and every restart re-scraped
already-indexed topics -- flushed rows were all duplicates, so
COUNT(*) never moved. Fixes: seq-tracked checkpoints ride along
with slices once covered rows commit; backfill skips fully
indexed topics; duplicate post upserts are cheap no-ops."""
import os
import sys
import tempfile
import threading
import unittest
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import Config
from forum_index.db import Database
from forum_index.web import App, serve


def make_db(tmp):
    config = Config()
    config.counterapi_namespace = ""  # hermetic: no real CounterAPI pull
    config.turso_url = ""
    config.turso_token = ""
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 3600  # manual flushes only
    db = Database(config)
    db.init_schema()
    return db


def post(pid, topic_id=100, **extra):
    return {"id": pid, "topic_id": topic_id, "category_id": 7,
            "author": "alice", "body_text": f"post {pid}",
            "body_bbcode": f"[b]post {pid}[/b]",
            "created_at": "2026-12-13 10:00:00", "position": pid,
            **extra}


class FrozenCountTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = make_db(self.tmp.name)

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def raw_state(self, key):
        rows = self.db.query(
            "SELECT value FROM scrape_state WHERE key=?", [key])
        return rows[0]["value"] if rows else None

    def test_checkpoint_persists_in_slice_despite_backlog(self):
        # Posts + checkpoint, then MORE posts (backlog remains).
        self.db.upsert_posts([post(i) for i in range(1, 6)])
        self.db.set_state("topic_page:100", "done")
        self.db.upsert_posts([post(i) for i in range(6, 106)])
        # One small slice: first 5 posts + the checkpoint they cover.
        self.db.flush_buffer(reason="test", max_rows=5)
        self.assertEqual(self.raw_state("topic_page:100"), "done")
        self.assertGreater(
            self.db.buffer_stats()["buffered_posts"], 0)

    def test_checkpoint_not_ahead_of_unflushed_rows(self):
        self.db.upsert_posts([post(i) for i in range(1, 6)])
        self.db.set_state("topic_page:100", "done")
        # Slice smaller than the covered rows: checkpoint must wait.
        self.db.flush_buffer(reason="test", max_rows=2)
        self.assertIsNone(self.raw_state("topic_page:100"))
        self.db.flush_buffer(reason="test", max_rows=3)
        self.assertEqual(self.raw_state("topic_page:100"), "done")

    def test_topic_post_counts(self):
        self.db.upsert_posts([post(i, topic_id=100) for i in range(1, 4)])
        self.db.flush_buffer()
        self.assertEqual(
            self.db.topic_post_counts([100, 101]), {100: 3})

    def test_duplicate_upsert_noop_but_fills_bbcode(self):
        self.db.upsert_posts([post(1, body_bbcode="")])
        self.db.flush_buffer()
        # Duplicate with BBCode fills the missing field.
        self.db.upsert_posts([post(1)])
        self.db.flush_buffer()
        self.assertEqual(self.db.post(1)["body_bbcode"], "[b]post 1[/b]")
        # Identical duplicate is a no-op (body unchanged).
        before = self.db.post(1)
        self.db.upsert_posts([post(1)])
        self.db.flush_buffer()
        self.assertEqual(self.db.post(1)["body_text"],
                         before["body_text"])
        # A real edit still applies.
        self.db.upsert_posts([post(
            1, body_text="changed",
            edited_at="2026-12-13 11:00:00")])
        self.db.flush_buffer()
        self.assertEqual(self.db.post(1)["body_text"], "changed")
    def test_topic_full_pages(self):
        # 45 posts in topic 100: pages 1-2 full, page 3 partial.
        self.db.upsert_posts([post(i) for i in range(1, 46)])
        self.db.flush_buffer()
        self.assertEqual(
            self.db.topic_full_pages([100, 101]), {100: {1, 2}})

    def test_posts_count_plain_text_endpoint(self):
        self.db.upsert_posts([post(i) for i in range(1, 4)])
        self.db.flush_buffer()
        self.db.refresh_posts_count()
        app = App(self.db, LatestPostsCache(100_000_000))
        server = serve(app, "127.0.0.1", 0)
        threading.Thread(target=server.serve_forever,
                         daemon=True).start()
        try:
            port = server.server_address[1]
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/api/posts-count",
                    timeout=10) as resp:
                self.assertIn("text/plain",
                              resp.headers["Content-Type"])
                self.assertEqual(resp.read().decode(), "3")
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
