"""Posts indexed = sum across ALL Turso accounts, refreshed in the
background every 15s (POSTS_COUNT_REFRESH_SECONDS)."""
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forum_index.cache import LatestPostsCache
from forum_index.config import CONFIG, Config
from forum_index.db import Database
from forum_index.web import App


class FakeAccount:
    """Fake Turso account with a settable posts row count."""

    def __init__(self, name, count=0, fail=None):
        self.name = name
        self.token = f"token-{name}"
        self.count = count
        self.fail = fail
        self.attempts = 0
        self.count_attempts = 0

    def pipeline(self, statements):
        self.attempts += 1
        if self.fail is not None:
            error = self.fail(statements)
            if error is not None:
                raise error
        results = []
        for sql, _args in statements:
            if sql.strip() == "SELECT COUNT(*) AS n FROM posts":
                self.count_attempts += 1
                results.append([{"n": self.count}])
            elif "COUNT(*)" in sql:
                # stats() aggregate query on the active account
                results.append([{
                    "categories": 1, "topics": 2, "posts": self.count,
                    "posts_with_bbcode": 0, "authors": 1,
                    "newest_post_at": "", "oldest_post_at": ""}])
            else:
                results.append([])
        return results


def make_db(tmp, fakes, rollover=True, refresh_seconds=0):
    config = Config()
    config.turso_url = "turso://primary.turso.io"
    config.turso_token = "token-primary"
    config.turso_rollover = rollover
    config.secondary_turso_accounts = ";".join(
        f"turso://{fake.name}.turso.io;{fake.token}"
        for fake in fakes[1:])
    config.database_path = os.path.join(tmp, "test.db")
    config.db_flush_seconds = 0
    config.posts_count_refresh_seconds = refresh_seconds
    db = Database(config)
    # Rollover off: only the primary client exists (config enforces).
    db._turso_clients = list(fakes) if rollover else [fakes[0]]
    db.turso = db._turso_clients[db._turso_active_index]
    db._retry_delays = (0.0, 0.0)
    return db


class PostsCountTests(unittest.TestCase):
    def test_default_refresh_15_everywhere(self):
        self.assertEqual(CONFIG.posts_count_refresh_seconds, 15)
        root = os.path.join(os.path.dirname(__file__), "..")
        for name in (".env", ".env.example"):
            with open(os.path.join(root, name)) as fh:
                self.assertIn("POSTS_COUNT_REFRESH_SECONDS=15",
                              fh.read(), name)
        with open(os.path.join(root, "render.yaml")) as fh:
            self.assertIn('key: POSTS_COUNT_REFRESH_SECONDS\n'
                          '        value: "15"', fh.read())

    def test_sum_across_all_accounts_rollover_on(self):
        with tempfile.TemporaryDirectory() as tmp:
            fakes = [FakeAccount("primary", 100),
                     FakeAccount("second", 250),
                     FakeAccount("third", 7)]
            db = make_db(tmp, fakes, rollover=True)
            try:
                status = db.refresh_posts_count()
                self.assertEqual(status["total"], 357)
                self.assertEqual(
                    [a["posts"] for a in status["per_account"]],
                    [100, 250, 7])
                self.assertFalse(status["stale"])
                self.assertTrue(status["updated_at"])
                # stats/homepage/admin value is the all-accounts sum,
                # not the active account's 100.
                stats = db.stats()
                self.assertEqual(stats["posts"], 357)
                self.assertEqual(stats["posts_per_account"][1]["posts"],
                                 250)
                self.assertEqual(
                    db.rollover_stats()["posts_per_account"][2]["posts"],
                    7)
                # Counting never triggers rollover/switching.
                self.assertEqual(db._turso_active_index, 0)
            finally:
                db.close()

    def test_primary_only_rollover_off(self):
        with tempfile.TemporaryDirectory() as tmp:
            fakes = [FakeAccount("primary", 42),
                     FakeAccount("second", 999)]
            db = make_db(tmp, fakes, rollover=False)
            try:
                status = db.refresh_posts_count()
                self.assertEqual(status["total"], 42)
                self.assertEqual(len(status["per_account"]), 1)
                self.assertEqual(fakes[1].attempts, 0)
            finally:
                db.close()

    def test_failure_keeps_last_good_and_marks_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", 100)
            second = FakeAccount("second", 50)
            db = make_db(tmp, [primary, second])
            try:
                self.assertEqual(db.refresh_posts_count()["total"], 150)
                # Primary now quota-exhausted/down; second keeps growing.
                primary.fail = lambda stmts: RuntimeError(
                    "Turso HTTP 403: storage limit exceeded")
                second.count = 80
                status = db.refresh_posts_count()
                # Last good primary (100) + fresh second (80).
                self.assertEqual(status["total"], 180)
                self.assertTrue(status["stale"])
                self.assertIn("account 1", status["error"])
                self.assertTrue(status["per_account"][0]["stale"])
                self.assertEqual(status["per_account"][0]["posts"], 100)
                self.assertFalse(status["per_account"][1]["stale"])
                self.assertEqual(db.stats()["posts"], 180)
                self.assertTrue(db.stats()["posts_count_stale"])
                # Recovery clears stale.
                primary.fail = None
                primary.count = 100
                status = db.refresh_posts_count()
                self.assertEqual(status["total"], 180)
                self.assertFalse(status["stale"])
            finally:
                db.close()

    def test_missing_posts_table_counts_zero_not_stale(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", 10)
            second = FakeAccount(
                "second",
                fail=lambda stmts: RuntimeError(
                    "Turso SQL error: no such table: posts"))
            db = make_db(tmp, [primary, second])
            try:
                status = db.refresh_posts_count()
                self.assertEqual(status["total"], 10)
                self.assertEqual(status["per_account"][1]["posts"], 0)
                self.assertFalse(status["stale"])
            finally:
                db.close()

    def test_background_refresh_repeats(self):
        with tempfile.TemporaryDirectory() as tmp:
            primary = FakeAccount("primary", 5)
            db = make_db(tmp, [primary], refresh_seconds=0)
            try:
                db.posts_count_refresh_seconds = 0.05
                db._start_posts_count_refresher()
                deadline = time.monotonic() + 5
                while primary.count_attempts < 3 \
                        and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertGreaterEqual(primary.count_attempts, 3)
                primary.count = 9
                deadline = time.monotonic() + 5
                while db.posts_count_status()["total"] != 9 \
                        and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertEqual(db.posts_count_status()["total"], 9)
            finally:
                db.close()

    def test_sqlite_and_web_overlay_beats_stats_ttl(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = Config()
            config.turso_url = ""
            config.turso_token = ""
            config.database_path = os.path.join(tmp, "test.db")
            config.db_flush_seconds = 0
            config.posts_count_refresh_seconds = 0
            db = Database(config)
            try:
                db.init_schema()
                db.upsert_posts([{
                    "id": 1, "topic_id": 1, "category_id": 1,
                    "author": "a", "body_text": "x", "body_bbcode": "",
                    "created_at": "2026-12-13 10:00:00", "position": 1}])
                db.refresh_posts_count()
                app = App(db, LatestPostsCache(1_000_000))
                self.assertEqual(app.cached_stats()["posts"], 1)
                db.upsert_posts([{
                    "id": 2, "topic_id": 1, "category_id": 1,
                    "author": "a", "body_text": "y", "body_bbcode": "",
                    "created_at": "2026-12-13 10:01:00", "position": 2}])
                # Background refresh lands; cached_stats (60s TTL for
                # the rest) must still show the new total at once.
                db.refresh_posts_count()
                stats = app.cached_stats()
                self.assertEqual(stats["posts"], 2)
                self.assertEqual(stats["posts_per_account"][0]["posts"], 2)
                admin = app.admin_stats()
                self.assertEqual(admin["posts"], 2)
                self.assertEqual(admin["posts_count"]["total"], 2)
            finally:
                db.close()


if __name__ == "__main__":
    unittest.main()
